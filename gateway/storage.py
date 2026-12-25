from dataclasses import asdict
import sqlite3
from contextlib import closing
from pathlib import Path

from gateway.request_record import RequestRecord

DB_PATH = Path(__file__).resolve().parents[1] / "data" / "gateway.db"


def init_db(path: Path = DB_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS request_records (
                id INTEGER PRIMARY KEY,
                request_id TEXT NOT NULL,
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
            );
            CREATE INDEX IF NOT EXISTS idx_request_id ON request_records(request_id);
            CREATE INDEX IF NOT EXISTS idx_tenant_start ON request_records(tenant_id, start_at);
        """)

INSERT_SQL = """
INSERT INTO request_records (
    request_id,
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
"""

def insert_record(record: RequestRecord, path: Path = DB_PATH):
    with closing(sqlite3.connect(path, timeout=5.0)) as conn:
        with conn:
            conn.execute(INSERT_SQL, asdict(record))
