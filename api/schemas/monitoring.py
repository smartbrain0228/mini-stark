"""
api/schemas/monitoring.py

Schémas Pydantic v2 pour la supervision et l'observabilité système en lecture seule (Lot E6.2).
"""

from __future__ import annotations

from typing import Optional

from .common import OptionalUtcDatetime, StarkApiBaseSchema, UtcDatetime


class PythonEngineStatusSchema(StarkApiBaseSchema):
    running: bool
    started_at: UtcDatetime
    uptime_sec: float
    active_environment: str
    configured_slots_count: int = 0
    active_slots_count: int = 0


class MarketReceiverStatusSchema(StarkApiBaseSchema):
    provider: str
    ws_connected: bool
    running: bool
    session_id: Optional[str] = None
    last_seq: int = 0
    subscribed_streams_count: int = 0
    subscribed_streams: tuple[str, ...] = ()
    candles_received_count: int = 0
    reconnect_count: int = 0
    heartbeat_timeouts_count: int = 0
    overflow_count: int = 0
    last_candle_received_at: dict[str, str] = {}
    last_error: Optional[str] = None


class StorageStatusSchema(StarkApiBaseSchema):
    supabase_connected: bool
    paper_sqlite_enabled: bool
    paper_sqlite_quarantined: bool
    paper_sqlite_quarantine_reason: Optional[str] = None
    paper_sqlite_schema_version: Optional[str] = None
    outbox_sqlite_open: bool
    local_slot_configs_enabled: bool


class SyncWorkersStatusSchema(StarkApiBaseSchema):
    paper_sync_enabled: bool
    paper_worker_running: bool
    paper_unsynced_count: int = 0
    paper_synced_total: int = 0
    paper_sync_errors: int = 0
    paper_consecutive_failures: int = 0
    exchange_worker_running: bool
    outbox_pending_count: int = 0
    outbox_synced_count: int = 0
    outbox_failed_count: int = 0
    outbox_oldest_pending_age_sec: Optional[float] = None
    exchange_events_succeeded: int = 0
    exchange_events_failed: int = 0
    exchange_catchup_synced: int = 0
    exchange_consecutive_failures: int = 0


class KnownErrorEntrySchema(StarkApiBaseSchema):
    source: str
    message: str
    recorded_at: OptionalUtcDatetime = None


class MonitoringOverviewSchema(StarkApiBaseSchema):
    engine: PythonEngineStatusSchema
    market: MarketReceiverStatusSchema
    storage: StorageStatusSchema
    workers: SyncWorkersStatusSchema
    recent_errors: tuple[KnownErrorEntrySchema, ...] = ()
    timestamp: UtcDatetime
