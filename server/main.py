import asyncio
import base64
import binascii
import json
import math
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
from typing import Optional

from fastapi import FastAPI, Depends, Request, Form, HTTPException, Query
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from jinja2 import Environment, FileSystemLoader
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from db import (
    init_db, get_db, Machine, RawDocument, DataItem, DataItemHistory, Label, Formula, EntityState, EntityHistory, DashboardPanel
)
from mtconnect import parse_mtconnect_current

DATA_DIR = os.environ.get("MTCONNECT_LAB_DATA", "/opt/mtconnect-lab/data")
APP_DIR = os.path.dirname(os.path.abspath(__file__))
APP_SECRET = os.environ.get("MTCONNECT_LAB_SECRET", "dev-secret")
LAB_PASSWORD = os.environ.get("MTCONNECT_LAB_PASSWORD", "")

jinja_env = Environment(loader=FileSystemLoader(os.path.join(APP_DIR, "templates")))


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    yield

app = FastAPI(title="MTConnect Lab", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=os.path.join(APP_DIR, "static")), name="static")


# ---------------------------------------------------------------------------
# Password protection (everything except /ingest/* and public dashboard views)
# ---------------------------------------------------------------------------

PUBLIC_GET_PREFIXES = (
    "/dashboard",
    "/api/auth",
    "/api/machines",
    "/api/machines/",
    "/openapi.json",
    "/docs",
    "/static/",
)

PROTECTED_METHODS = {"POST", "PUT", "PATCH", "DELETE"}

def _is_public(request: Request) -> bool:
    path = request.url.path
    method = request.method.upper()
    # Ingest is always public (API-key gated inside endpoints)
    if path.startswith("/ingest/"):
        return True
    # Public read-only dashboard and machine data
    if method == "GET" and any(path.startswith(p) for p in PUBLIC_GET_PREFIXES):
        return True
    return False


@app.middleware("http")
async def password_middleware(request: Request, call_next):
    if _is_public(request):
        return await call_next(request)
    if not LAB_PASSWORD:
        return await call_next(request)

    auth = request.headers.get("authorization")
    if not auth:
        return JSONResponse(status_code=401, headers={"WWW-Authenticate": "Basic"}, content={"detail": "Authentication required"})
    try:
        scheme, creds = auth.split(" ", 1)
        if scheme.lower() != "basic":
            raise ValueError
        decoded = base64.b64decode(creds).decode("utf-8", errors="replace")
        user, pw = decoded.split(":", 1)
    except Exception:
        return JSONResponse(status_code=401, headers={"WWW-Authenticate": "Basic"}, content={"detail": "Invalid auth header"})

    if pw != LAB_PASSWORD:
        return JSONResponse(status_code=401, headers={"WWW-Authenticate": "Basic"}, content={"detail": "Invalid password"})
    return await call_next(request)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

async def machine_for_key(machine_id: str, api_key: str, session: AsyncSession) -> Machine:
    row = await session.scalar(select(Machine).where(Machine.id == machine_id))
    if row is None:
        raise HTTPException(status_code=404, detail="Machine not found")
    if row.api_key != api_key:
        raise HTTPException(status_code=401, detail="Invalid API key")
    return row


def _now():
    return datetime.now(timezone.utc)


def _safe_eval(expr: str, env: dict):
    """Evaluate a formula expression in a restricted environment."""
    allowed = {
        "__builtins__": {},
        "math": math,
        "abs": abs,
        "round": round,
        "min": min,
        "max": max,
        "float": float,
        "int": int,
        "str": str,
        "len": len,
        "timedelta": timedelta,
        "now": _now,
    }
    allowed.update(env)
    try:
        return eval(expr, {"__builtins__": {}}, allowed)
    except Exception as e:
        return {"_error": str(e)}


def _coerce_value(val):
    if val is None:
        return None
    s = str(val)
    try:
        return int(s)
    except ValueError:
        pass
    try:
        return float(s)
    except ValueError:
        pass
    return s


def _to_json(value):
    if value is None:
        return "null"
    return json.dumps(value, default=str)


async def _label_to_item_id(machine_id: str, label: str, session: AsyncSession) -> Optional[str]:
    row = await session.scalar(
        select(Label).where(Label.machine_id == machine_id, Label.label == label)
    )
    return row.data_item_id if row else None


async def _compute_elapsed(machine_id: str, label: str, threshold: float, session: AsyncSession) -> float:
    """Seconds since the labeled value last crossed above threshold."""
    item_id = await _label_to_item_id(machine_id, label, session)
    if not item_id:
        return 0.0
    current = await session.scalar(
        select(DataItem).where(
            DataItem.machine_id == machine_id,
            DataItem.data_item_id == item_id,
        )
    )
    if not current or current.current_value is None:
        return 0.0
    try:
        cur_val = float(current.current_value)
    except (ValueError, TypeError):
        cur_val = 0.0
    now = _now().replace(tzinfo=None)
    if cur_val <= threshold:
        return 0.0
    # Last time value was at or below threshold.
    row = await session.execute(
        select(DataItemHistory)
        .where(
            DataItemHistory.machine_id == machine_id,
            DataItemHistory.data_item_id == item_id,
        )
        .order_by(DataItemHistory.seen_at.desc())
    )
    rows = row.scalars().all()
    for h in rows:
        try:
            v = float(h.value) if h.value is not None else 0.0
        except (ValueError, TypeError):
            v = 0.0
        if v <= threshold:
            return max(0.0, (now - h.seen_at).total_seconds())
    # Never crossed back down; count from first observation.
    if rows:
        return max(0.0, (now - rows[-1].seen_at).total_seconds())
    return 0.0


async def _compute_count(machine_id: str, label: str, seconds: float, session: AsyncSession) -> int:
    """Number of distinct values in the last N seconds."""
    item_id = await _label_to_item_id(machine_id, label, session)
    if not item_id:
        return 0
    since = _now().replace(tzinfo=None) - timedelta(seconds=seconds)
    result = await session.execute(
        select(DataItemHistory.value)
        .where(
            DataItemHistory.machine_id == machine_id,
            DataItemHistory.data_item_id == item_id,
            DataItemHistory.seen_at >= since,
        )
        .order_by(DataItemHistory.seen_at.desc())
    )
    values = [r[0] for r in result.all()]
    return len(set(values))


_elapsed_re = re.compile(r"elapsed\(\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:,\s*([^)]+))?\s*\)")
_count_re = re.compile(r"count\(\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:,\s*([^)]+))?\s*\)")


async def _precompute_helpers(machine_id: str, expression: str, session: AsyncSession) -> str:
    # Process from right to left so string replacements don't shift earlier matches.
    matches = []
    for match in _elapsed_re.finditer(expression):
        threshold = 0.0
        if match.group(2):
            try:
                threshold = float(match.group(2).strip())
            except ValueError:
                pass
        matches.append((match.start(), match.end(), "elapsed", match.group(1), threshold))
    for match in _count_re.finditer(expression):
        seconds = 60.0
        if match.group(2):
            try:
                seconds = float(match.group(2).strip())
            except ValueError:
                pass
        matches.append((match.start(), match.end(), "count", match.group(1), seconds))
    matches.sort(key=lambda x: x[0], reverse=True)
    for start, end, kind, label, arg in matches:
        if kind == "elapsed":
            val = await _compute_elapsed(machine_id, label, arg, session)
        else:
            val = await _compute_count(machine_id, label, arg, session)
        expression = expression[:start] + str(val) + expression[end:]
    return expression


async def _update_entity_for_label(
    machine_id: str, label_row: Label, session: AsyncSession
):
    item = await session.scalar(
        select(DataItem).where(
            DataItem.machine_id == machine_id,
            DataItem.data_item_id == label_row.data_item_id,
        )
    )
    value = None
    if item:
        value = _coerce_value(item.current_value)

    existing = await session.scalar(
        select(EntityState).where(
            EntityState.machine_id == machine_id,
            EntityState.label == label_row.label,
        )
    )
    if existing:
        existing.value_json = _to_json(value)
        existing.last_updated = _now()
    else:
        session.add(EntityState(
            machine_id=machine_id,
            label=label_row.label,
            source_type="tag",
            source_id=label_row.data_item_id,
            value_json=_to_json(value),
            last_updated=_now(),
        ))


async def _evaluate_formulas(machine_id: str, session: AsyncSession):
    # Build entity environment from current entity states + raw data items.
    labels = await session.scalars(
        select(Label).where(Label.machine_id == machine_id)
    )
    env = {}
    for label_row in labels:
        item = await session.scalar(
            select(DataItem).where(
                DataItem.machine_id == machine_id,
                DataItem.data_item_id == label_row.data_item_id,
            )
        )
        env[label_row.label] = _coerce_value(item.current_value) if item else None

    formulas = await session.scalars(
        select(Formula).where(Formula.machine_id == machine_id)
    )
    for formula in formulas:
        expr = await _precompute_helpers(machine_id, formula.expression, session)
        result = _safe_eval(expr, env)
        state = await session.scalar(
            select(EntityState).where(
                EntityState.machine_id == machine_id,
                EntityState.label == formula.name,
            )
        )
        if state:
            state.value_json = _to_json(result)
            state.last_updated = _now()
        else:
            session.add(EntityState(
                machine_id=machine_id,
                label=formula.name,
                source_type="formula",
                source_id=formula.name,
                value_json=_to_json(result),
                last_updated=_now(),
            ))
        # Make formula outputs available to later formulas.
        env[formula.name] = result if not isinstance(result, dict) or "_error" not in result else None


async def _record_entity_history(machine_id: str, session: AsyncSession):
    rows = (await session.scalars(
        select(EntityState).where(EntityState.machine_id == machine_id)
    )).all()
    for r in rows:
        session.add(EntityHistory(
            machine_id=machine_id,
            label=r.label,
            value_json=r.value_json,
            recorded_at=_now(),
        ))

@app.post("/ingest/{machine_id}")
async def ingest(
    machine_id: str,
    request: Request,
    api_key: str = Query(...),
    doc_type: str = Query("current"),
    session: AsyncSession = Depends(get_db),
):
    await machine_for_key(machine_id, api_key, session)
    body = await request.body()
    xml_text = body.decode("utf-8", errors="replace")

    session.add(RawDocument(
        machine_id=machine_id,
        doc_type=doc_type,
        xml_text=xml_text,
    ))

    items = parse_mtconnect_current(xml_text, machine_id)
    seen_ids = set()
    now = _now()
    for item in items:
        did = item["data_item_id"]
        if not did:
            continue
        seen_ids.add(did)
        existing = await session.scalar(
            select(DataItem).where(
                DataItem.machine_id == machine_id,
                DataItem.data_item_id == did,
            )
        )
        value_changed = True
        if existing:
            value_changed = existing.current_value != item.get("value")
            existing.category = item.get("category") or existing.category
            existing.item_type = item.get("item_type") or existing.item_type
            existing.sub_type = item.get("sub_type") or existing.sub_type
            existing.units = item.get("units") or existing.units
            existing.current_value = item.get("value")
            existing.last_sequence = item.get("sequence")
            existing.last_seen_at = now
        else:
            session.add(DataItem(
                machine_id=machine_id,
                data_item_id=did,
                category=item.get("category"),
                item_type=item.get("item_type"),
                sub_type=item.get("sub_type"),
                units=item.get("units"),
                current_value=item.get("value"),
                last_sequence=item.get("sequence"),
                first_seen_at=now,
                last_seen_at=now,
            ))
        if value_changed:
            session.add(DataItemHistory(
                machine_id=machine_id,
                data_item_id=did,
                value=item.get("value"),
                sequence=item.get("sequence"),
                seen_at=now,
            ))

    await session.commit()

    # Update entity states for any labels attached to this machine.
    labels = await session.scalars(
        select(Label).where(Label.machine_id == machine_id)
    )
    for label_row in labels:
        await _update_entity_for_label(machine_id, label_row, session)
    await _evaluate_formulas(machine_id, session)
    await _record_entity_history(machine_id, session)
    await session.commit()

    return {
        "ok": True,
        "machine_id": machine_id,
        "doc_type": doc_type,
        "items_received": len(items),
        "unique_ids": len(seen_ids),
    }


@app.get("/", response_class=HTMLResponse)
async def index(request: Request, session: AsyncSession = Depends(get_db)):
    machines = (await session.scalars(select(Machine))).all()
    html = jinja_env.get_template("index.html").render(request=request, machines=machines)
    return HTMLResponse(content=html, headers={"Cache-Control": "no-cache, no-store, must-revalidate"})


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard_page(request: Request, session: AsyncSession = Depends(get_db)):
    machines = (await session.scalars(select(Machine))).all()
    html = jinja_env.get_template("dashboard.html").render(request=request, machines=machines)
    return HTMLResponse(content=html, headers={"Cache-Control": "no-cache, no-store, must-revalidate"})


# ---------------------------------------------------------------------------
# API: machines (admin bootstrap)
# ---------------------------------------------------------------------------

@app.get("/api/auth")
async def auth_status(request: Request):
    """Returns whether the current request is authenticated as admin."""
    authed = False
    if LAB_PASSWORD:
        auth = request.headers.get("authorization")
        if auth:
            try:
                scheme, creds = auth.split(" ", 1)
                if scheme.lower() == "basic":
                    decoded = base64.b64decode(creds).decode("utf-8", errors="replace")
                    user, pw = decoded.split(":", 1)
                    authed = pw == LAB_PASSWORD
            except Exception:
                pass
    else:
        authed = True
    return {"authenticated": authed}


@app.get("/api/machines")
async def list_machines(session: AsyncSession = Depends(get_db)):
    rows = (await session.scalars(select(Machine))).all()
    return [{"id": r.id, "name": r.name} for r in rows]


@app.post("/api/machines")
async def create_machine(
    id: str = Form(...),
    name: str = Form(...),
    api_key: str = Form(...),
    session: AsyncSession = Depends(get_db),
):
    existing = await session.scalar(select(Machine).where(Machine.id == id))
    if existing:
        raise HTTPException(status_code=409, detail="Machine id exists")
    session.add(Machine(id=id, name=name, api_key=api_key))
    await session.commit()
    return {"id": id, "name": name, "api_key": api_key}


# ---------------------------------------------------------------------------
# API: dashboard panels
# ---------------------------------------------------------------------------

@app.get("/api/machines/{machine_id}/dashboard")
async def get_dashboard(machine_id: str, session: AsyncSession = Depends(get_db)):
    rows = (await session.scalars(
        select(DashboardPanel).where(DashboardPanel.machine_id == machine_id)
            .order_by(DashboardPanel.y, DashboardPanel.x)
    )).all()
    return [
        {
            "panel_id": r.panel_id,
            "title": r.title,
            "label": r.label,
            "display_type": r.display_type,
            "color": r.color,
            "unit": r.unit,
            "x": r.x,
            "y": r.y,
            "w": r.w,
            "h": r.h,
        }
        for r in rows
    ]


@app.post("/api/machines/{machine_id}/dashboard")
async def create_panel(
    machine_id: str,
    panel_id: str = Form(...),
    label: str = Form(...),
    display_type: str = Form("value"),
    title: Optional[str] = Form(None),
    color: Optional[str] = Form(None),
    unit: Optional[str] = Form(None),
    x: int = Form(0),
    y: int = Form(0),
    w: int = Form(2),
    h: int = Form(2),
    session: AsyncSession = Depends(get_db),
):
    existing = await session.scalar(
        select(DashboardPanel).where(
            DashboardPanel.machine_id == machine_id,
            DashboardPanel.panel_id == panel_id,
        )
    )
    if existing:
        raise HTTPException(status_code=409, detail="Panel id exists")
    session.add(DashboardPanel(
        machine_id=machine_id,
        panel_id=panel_id,
        title=title,
        label=label,
        display_type=display_type,
        color=color,
        unit=unit,
        x=x, y=y, w=w, h=h,
    ))
    await session.commit()
    return {"panel_id": panel_id, "label": label, "display_type": display_type}


@app.put("/api/machines/{machine_id}/dashboard/{panel_id}")
async def update_panel(
    machine_id: str,
    panel_id: str,
    label: Optional[str] = Form(None),
    display_type: Optional[str] = Form(None),
    title: Optional[str] = Form(None),
    color: Optional[str] = Form(None),
    x: Optional[int] = Form(None),
    y: Optional[int] = Form(None),
    w: Optional[int] = Form(None),
    h: Optional[int] = Form(None),
    session: AsyncSession = Depends(get_db),
):
    row = await session.scalar(
        select(DashboardPanel).where(
            DashboardPanel.machine_id == machine_id,
            DashboardPanel.panel_id == panel_id,
        )
    )
    if not row:
        raise HTTPException(status_code=404, detail="Panel not found")
    if label is not None: row.label = label
    if display_type is not None: row.display_type = display_type
    if title is not None: row.title = title
    if color is not None: row.color = color
    if unit is not None: row.unit = unit
    if x is not None: row.x = x
    if y is not None: row.y = y
    if w is not None: row.w = w
    if h is not None: row.h = h
    await session.commit()
    return {"panel_id": panel_id}


@app.delete("/api/machines/{machine_id}/dashboard/{panel_id}")
async def delete_panel(
    machine_id: str,
    panel_id: str,
    session: AsyncSession = Depends(get_db),
):
    row = await session.scalar(
        select(DashboardPanel).where(
            DashboardPanel.machine_id == machine_id,
            DashboardPanel.panel_id == panel_id,
        )
    )
    if row:
        await session.delete(row)
        await session.commit()
    return {"ok": True}


# ---------------------------------------------------------------------------
# API: entity history (for sparklines)
# ---------------------------------------------------------------------------

@app.get("/api/machines/{machine_id}/entities/{label}/history")
async def entity_history(
    machine_id: str,
    label: str,
    minutes: int = Query(60, ge=1, le=1440),
    session: AsyncSession = Depends(get_db),
):
    since = _now() - timedelta(minutes=minutes)
    rows = (await session.scalars(
        select(EntityHistory)
        .where(
            EntityHistory.machine_id == machine_id,
            EntityHistory.label == label,
            EntityHistory.recorded_at >= since,
        )
        .order_by(EntityHistory.recorded_at)
    )).all()
    return [
        {
            "recorded_at": r.recorded_at.isoformat(),
            "value": json.loads(r.value_json) if r.value_json is not None else None,
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# API: data items
# ---------------------------------------------------------------------------

@app.get("/api/machines/{machine_id}/items")
async def list_items(
    machine_id: str,
    session: AsyncSession = Depends(get_db),
    search: Optional[str] = None,
):
    stmt = select(DataItem).where(DataItem.machine_id == machine_id)
    if search:
        stmt = stmt.where(
            DataItem.data_item_id.contains(search)
            | DataItem.item_type.contains(search)
        )
    stmt = stmt.order_by(DataItem.last_seen_at.desc())
    rows = (await session.scalars(stmt)).all()
    labels = {
        r.data_item_id: r.label
        for r in (await session.scalars(
            select(Label).where(Label.machine_id == machine_id)
        )).all()
    }
    return [
        {
            "id": r.data_item_id,
            "category": r.category,
            "type": r.item_type,
            "sub_type": r.sub_type,
            "units": r.units,
            "value": r.current_value,
            "label": labels.get(r.data_item_id),
            "last_seen_at": r.last_seen_at.isoformat() if r.last_seen_at else None,
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# API: labels
# ---------------------------------------------------------------------------

@app.post("/api/machines/{machine_id}/labels")
async def set_label(
    machine_id: str,
    data_item_id: str = Form(...),
    label: str = Form(...),
    description: Optional[str] = Form(None),
    session: AsyncSession = Depends(get_db),
):
    # Validate label is a valid identifier.
    label = label.strip().replace(" ", "_")
    if not label or not label[0].isalpha():
        raise HTTPException(status_code=400, detail="Label must start with a letter")

    existing = await session.scalar(
        select(Label).where(
            Label.machine_id == machine_id,
            Label.data_item_id == data_item_id,
        )
    )
    if existing:
        existing.label = label
        existing.description = description
    else:
        session.add(Label(
            machine_id=machine_id,
            data_item_id=data_item_id,
            label=label,
            description=description,
        ))
    await session.commit()

    # Sync entity state.
    label_row = await session.scalar(
        select(Label).where(
            Label.machine_id == machine_id,
            Label.data_item_id == data_item_id,
        )
    )
    await _update_entity_for_label(machine_id, label_row, session)
    await _evaluate_formulas(machine_id, session)
    await session.commit()
    return {"machine_id": machine_id, "data_item_id": data_item_id, "label": label}


@app.delete("/api/machines/{machine_id}/labels/{data_item_id}")
async def delete_label(
    machine_id: str,
    data_item_id: str,
    session: AsyncSession = Depends(get_db),
):
    row = await session.scalar(
        select(Label).where(
            Label.machine_id == machine_id,
            Label.data_item_id == data_item_id,
        )
    )
    if row:
        await session.delete(row)
        # Remove entity state too.
        state = await session.scalar(
            select(EntityState).where(
                EntityState.machine_id == machine_id,
                EntityState.label == row.label,
            )
        )
        if state:
            await session.delete(state)
        await session.commit()
    return {"ok": True}


# ---------------------------------------------------------------------------
# API: formulas
# ---------------------------------------------------------------------------

@app.get("/api/machines/{machine_id}/formulas")
async def list_formulas(machine_id: str, session: AsyncSession = Depends(get_db)):
    rows = (await session.scalars(
        select(Formula).where(Formula.machine_id == machine_id)
    )).all()
    return [
        {"name": r.name, "expression": r.expression, "description": r.description}
        for r in rows
    ]


@app.post("/api/machines/{machine_id}/formulas")
async def create_formula(
    machine_id: str,
    name: str = Form(...),
    expression: str = Form(...),
    description: Optional[str] = Form(None),
    session: AsyncSession = Depends(get_db),
):
    name = name.strip().replace(" ", "_")
    if not name or not name[0].isalpha():
        raise HTTPException(status_code=400, detail="Name must start with a letter")

    existing = await session.scalar(
        select(Formula).where(
            Formula.machine_id == machine_id,
            Formula.name == name,
        )
    )
    if existing:
        existing.expression = expression
        existing.description = description
    else:
        session.add(Formula(
            machine_id=machine_id,
            name=name,
            expression=expression,
            description=description,
        ))
    await session.commit()

    await _evaluate_formulas(machine_id, session)
    await session.commit()
    return {"machine_id": machine_id, "name": name, "expression": expression}


@app.delete("/api/machines/{machine_id}/formulas/{name}")
async def delete_formula(
    machine_id: str,
    name: str,
    session: AsyncSession = Depends(get_db),
):
    row = await session.scalar(
        select(Formula).where(
            Formula.machine_id == machine_id,
            Formula.name == name,
        )
    )
    if row:
        await session.delete(row)
        state = await session.scalar(
            select(EntityState).where(
                EntityState.machine_id == machine_id,
                EntityState.label == name,
            )
        )
        if state:
            await session.delete(state)
        await session.commit()
    return {"ok": True}


# ---------------------------------------------------------------------------
# API: entities (the Home-Assistant-like view)
# ---------------------------------------------------------------------------

@app.get("/api/machines/{machine_id}/entities")
async def list_entities(machine_id: str, session: AsyncSession = Depends(get_db)):
    rows = (await session.scalars(
        select(EntityState).where(EntityState.machine_id == machine_id)
            .order_by(EntityState.label)
    )).all()
    return [
        {
            "label": r.label,
            "source_type": r.source_type,
            "source_id": r.source_id,
            "value": json.loads(r.value_json) if r.value_json is not None else None,
            "last_updated": r.last_updated.isoformat() if r.last_updated else None,
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# API: raw replay for debugging
# ---------------------------------------------------------------------------

@app.get("/api/machines/{machine_id}/raw/latest")
async def latest_raw(
    machine_id: str,
    doc_type: Optional[str] = Query(None),
    session: AsyncSession = Depends(get_db),
):
    stmt = select(RawDocument).where(RawDocument.machine_id == machine_id)
    if doc_type:
        stmt = stmt.where(RawDocument.doc_type == doc_type)
    stmt = stmt.order_by(RawDocument.received_at.desc()).limit(1)
    row = await session.scalar(stmt)
    if not row:
        raise HTTPException(status_code=404, detail="No raw document found")
    return {
        "received_at": row.received_at.isoformat(),
        "doc_type": row.doc_type,
        "xml": row.xml_text,
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=False)
