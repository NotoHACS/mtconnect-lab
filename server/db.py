import os
from datetime import datetime, timezone
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import declarative_base, sessionmaker
from sqlalchemy import Column, String, DateTime, Integer, Float, Text, UniqueConstraint

DATA_DIR = os.environ.get("MTCONNECT_LAB_DATA", "/opt/mtconnect-lab/data")
os.makedirs(DATA_DIR, exist_ok=True)
DB_PATH = os.path.join(DATA_DIR, "lab.db")

engine = create_async_engine(f"sqlite+aiosqlite:///{DB_PATH}", echo=False)
Base = declarative_base()
async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


class Machine(Base):
    __tablename__ = "machines"
    id = Column(String, primary_key=True)  # e.g. cnc12
    name = Column(String, nullable=False)
    api_key = Column(String, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


class RawDocument(Base):
    __tablename__ = "raw_documents"
    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String, nullable=False, index=True)
    received_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), index=True)
    doc_type = Column(String, nullable=False)  # current / sample / assets
    xml_text = Column(Text, nullable=False)


class DataItem(Base):
    __tablename__ = "data_items"
    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String, nullable=False, index=True)
    data_item_id = Column(String, nullable=False, index=True)
    category = Column(String, nullable=True)  # SAMPLE, EVENT, CONDITION
    item_type = Column(String, nullable=True)  # e.g. SPINDLE_SPEED
    sub_type = Column(String, nullable=True)
    units = Column(String, nullable=True)
    current_value = Column(Text, nullable=True)
    last_sequence = Column(String, nullable=True)
    first_seen_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    last_seen_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    __table_args__ = (UniqueConstraint("machine_id", "data_item_id", name="uix_machine_item"),)


class DataItemHistory(Base):
    __tablename__ = "data_item_history"
    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String, nullable=False, index=True)
    data_item_id = Column(String, nullable=False, index=True)
    value = Column(Text, nullable=True)
    sequence = Column(String, nullable=True)
    seen_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), index=True)


class Label(Base):
    __tablename__ = "labels"
    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String, nullable=False, index=True)
    data_item_id = Column(String, nullable=False, index=True)
    label = Column(String, nullable=False, index=True)  # entity id, e.g. cnc12_spindle_speed
    description = Column(Text, nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    __table_args__ = (UniqueConstraint("machine_id", "data_item_id", name="uix_machine_item_label"),
                      UniqueConstraint("machine_id", "label", name="uix_machine_label"))


class Formula(Base):
    __tablename__ = "formulas"
    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String, nullable=False, index=True)
    name = Column(String, nullable=False)  # entity id, e.g. cnc12_cycle_time
    expression = Column(Text, nullable=False)
    description = Column(Text, nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    __table_args__ = (UniqueConstraint("machine_id", "name", name="uix_machine_formula"),)


class EntityState(Base):
    __tablename__ = "entity_states"
    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String, nullable=False, index=True)
    label = Column(String, nullable=False, index=True)
    source_type = Column(String, nullable=False)  # tag / formula
    source_id = Column(String, nullable=False)  # data_item_id or formula name
    value_json = Column(Text, nullable=True)
    last_updated = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    __table_args__ = (UniqueConstraint("machine_id", "label", name="uix_machine_entity_state"),)


class EntityHistory(Base):
    __tablename__ = "entity_history"
    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String, nullable=False, index=True)
    label = Column(String, nullable=False, index=True)
    value_json = Column(Text, nullable=True)
    recorded_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), index=True)


class DashboardPanel(Base):
    __tablename__ = "dashboard_panels"
    id = Column(Integer, primary_key=True, autoincrement=True)
    machine_id = Column(String, nullable=False, index=True)
    panel_id = Column(String, nullable=False, index=True)
    title = Column(String, nullable=True)
    label = Column(String, nullable=False)
    display_type = Column(String, nullable=False, default="value")  # value, status, gauge, sparkline
    color = Column(String, nullable=True)
    unit = Column(String, nullable=True)
    x = Column(Integer, default=0)
    y = Column(Integer, default=0)
    w = Column(Integer, default=2)
    h = Column(Integer, default=2)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    __table_args__ = (UniqueConstraint("machine_id", "panel_id", name="uix_machine_panel"),)


async def init_db():
    from sqlalchemy import text
    def _migrate(conn):
        Base.metadata.create_all(conn)
        # ensure dashboard_panels.unit column exists
        result = conn.execute(text("PRAGMA table_info(dashboard_panels)"))
        cols = {r[1] for r in result.fetchall()}
        if "unit" not in cols:
            conn.execute(text("ALTER TABLE dashboard_panels ADD COLUMN unit TEXT"))
    async with engine.begin() as conn:
        await conn.run_sync(_migrate)


async def get_db():
    async with async_session() as session:
        yield session
