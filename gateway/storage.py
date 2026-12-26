from dataclasses import asdict
import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import uuid4

from gateway.request_record import RequestRecord

DB_PATH = Path(__file__).resolve().parents[1] / "data" / "gateway.db"


CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS request_records (
    request_id TEXT PRIMARY KEY NOT NULL,
    client_request_id TEXT,
    tenant_id TEXT,
    model TEXT,
    http_status INTEGER,
    error_code TEXT,
    request_status TEXT NOT NULL,
    usage_status TEXT NOT NULL,
    prompt_tokens INTEGER,
    completion_tokens INTEGER,
    reserved_tokens INTEGER,
    settlement_status TEXT,
    settlement_tokens INTEGER,
    start_at INTEGER NOT NULL,
    first_output_time INTEGER,
    ended_at INTEGER NOT NULL
)
"""


def init_db(path: Path = DB_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("PRAGMA journal_mode=WAL")
        # Serialize schema checks and migration across concurrently starting workers.
        conn.execute("BEGIN IMMEDIATE")
        columns = {row[1]: row[5] for row in conn.execute("PRAGMA table_info(request_records)")}
        legacy = columns.get("id") == 1 and "client_request_id" not in columns
        if legacy:
            conn.execute("ALTER TABLE request_records RENAME TO request_records_legacy")
        conn.execute(CREATE_TABLE_SQL)
        if legacy:
            # Old IDs can repeat. Keep each for lookup, assigning a fresh internal ID per row.
            conn.create_function("new_request_id", 0, lambda: uuid4().hex)
            conn.execute("""
                INSERT INTO request_records (
                    request_id, client_request_id, tenant_id, model, http_status, error_code,
                    request_status, usage_status, prompt_tokens, completion_tokens, reserved_tokens,
                    settlement_status, settlement_tokens, start_at, first_output_time, ended_at
                )
                SELECT new_request_id(), request_id, tenant_id, model, http_status, error_code,
                    request_status, usage_status, prompt_tokens, completion_tokens, reserved_tokens,
                    CASE WHEN settlement_status = 'reduction' THEN 'extra_charge' ELSE settlement_status END,
                    settlement_tokens, start_at, first_output_time, ended_at
                FROM request_records_legacy
            """)
            conn.execute("DROP TABLE request_records_legacy")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_client_request_id ON request_records(client_request_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_tenant_start ON request_records(tenant_id, start_at)")


INSERT_SQL = """
INSERT INTO request_records (
    request_id,
    client_request_id,
    tenant_id,
    model,
    http_status,
    error_code,
    request_status,
    usage_status,
    prompt_tokens,
    completion_tokens,
    reserved_tokens,
    settlement_status,
    settlement_tokens,
    start_at,
    first_output_time,
    ended_at
)
VALUES (
    :request_id,
    :client_request_id,
    :tenant_id,
    :model,
    :http_status,
    :error_code,
    :request_status,
    :usage_status,
    :prompt_tokens,
    :completion_tokens,
    :reserved_tokens,
    :settlement_status,
    :settlement_tokens,
    :start_at,
    :first_output_time,
    :ended_at
)
ON CONFLICT(request_id) DO NOTHING
"""

def insert_record(record: RequestRecord, path: Path = DB_PATH):
    with closing(sqlite3.connect(path, timeout=5.0)) as conn:
        with conn:
            conn.execute(INSERT_SQL, asdict(record))


def get_record(request_id: str, path: Path = DB_PATH) -> RequestRecord | None:
    """Look up a record by gateway request ID, returning None if absent."""
    with closing(sqlite3.connect(path, timeout=5.0)) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            "SELECT * FROM request_records WHERE request_id = ?", (request_id,)
        ).fetchone()
        return RequestRecord(**dict(row)) if row is not None else None
