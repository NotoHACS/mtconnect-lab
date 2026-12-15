# MTConnect Lab

Raw MTConnect XML ingest, tag labeling, formulas, and entity dashboard.

## Repo layout

- `server/` — FastAPI + SQLite backend and web UI
- `forwarder/` — Windows forwarder that POSTs full MTConnect XML every 5s
- `.github/workflows/build-forwarder.yml` — GitHub Actions builds a single `.exe`

## Server deploy

```bash
cd server
python3 -m venv venv
venv/bin/pip install -r requirements.txt
MTCONNECT_LAB_PASSWORD=your-password venv/bin/uvicorn main:app --host 0.0.0.0 --port 8000
```

`MTCONNECT_LAB_PASSWORD` protects the UI and admin API. `/ingest/*` is protected only by per-machine API keys.

## Forwarder usage

Download the latest `mtconnect-forwarder.exe` from [Releases](https://github.com/NotoHACS/mtconnect-lab/releases) or the GitHub Actions artifact.

```powershell
mtconnect-forwarder.exe `
  --agent-url http://localhost:5000 `
  --lab-url https://mtconnect-lab.fehustn.cc `
  --machine-id cnc12 `
  --api-key "your-machine-api-key" `
  --interval 5
```

## Concepts

1. **Ingest** — forwarder sends raw `/current` (and optional `/assets`) XML to `/ingest/{machine_id}?api_key=...`.
2. **Tags** — the server parses every data item, including Okuma common variables as `VC40`, `VC41`, etc.
3. **Labels** — give a tag a friendly entity name.
4. **Formulas** — write expressions using entity names. Two helpers are precomputed:
   - `elapsed(label, threshold=0)` — seconds since the value was last at/below threshold.
   - `count(label, seconds=60)` — number of distinct values in the last N seconds.
5. **Entities** — labels + formula outputs become the HA-like entity list the dashboard shows.

## Admin API

- `POST /api/machines` — register a machine (`id`, `name`, `api_key`).
- `GET|POST /api/machines/{id}/labels` — label a tag.
- `GET|POST /api/machines/{id}/formulas` — add a formula.
- `GET /api/machines/{id}/entities` — current entity values.
- `GET /api/machines/{id}/items` — all seen tags/values.
- `GET /api/machines/{id}/raw/latest` — latest raw XML document.
