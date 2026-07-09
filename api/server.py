import asyncio
import json
import logging
import re
import os
import time
import uuid
import datetime

import pandas as pd
from fastapi import FastAPI, Request, UploadFile, File, Form, HTTPException

from config import Settings
from agent.planner import DataAnalystAgent
from core.storage import Storage
from core.rate_limiter import RateLimiter
from core.spark_engine import SparkExecutionEngine
from core.observability import configure_logging, log_event, new_request_id, request_id_var, timed

configure_logging()
logger = logging.getLogger(__name__)
app = FastAPI()
settings = Settings()
agent = DataAnalystAgent(settings)
storage = Storage(settings.storage_db_path)
# One shared rate-limit budget for the whole (unauthenticated) deployment --
# a safety net against a runaway client burning through the LLM API budget,
# not a per-user control, since there are no per-user identities here.
rate_limiter = RateLimiter(settings.rate_limit_requests, settings.rate_limit_window_seconds)
_RATE_LIMIT_KEY = "global"

# Persistent storage directory
PERSIST_DIR = "persistent_uploads"
os.makedirs(PERSIST_DIR, exist_ok=True)

_VALID_TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_UPLOAD_CHUNK_SIZE = 1024 * 1024  # 1 MB
_MAX_UPLOAD_BYTES = settings.max_upload_mb * 1024 * 1024


def _enforce_rate_limit():
    if not rate_limiter.check(_RATE_LIMIT_KEY):
        retry_after = rate_limiter.retry_after_seconds(_RATE_LIMIT_KEY)
        raise HTTPException(
            status_code=429,
            detail=f"Rate limit exceeded ({settings.rate_limit_requests} requests per {int(settings.rate_limit_window_seconds)}s). Try again shortly.",
            headers={"Retry-After": str(int(retry_after) + 1)},
        )


@app.middleware("http")
async def request_context_middleware(request: Request, call_next):
    """
    Assigns every inbound request a short id, stamps it into a contextvar so
    every log line emitted anywhere while handling this request (including
    deep inside agent/planner.py) carries it automatically, and logs the
    request's outcome + latency on the way out.
    """
    token = request_id_var.set(new_request_id())
    start = time.monotonic()
    try:
        response = await call_next(request)
        log_event(
            logger, "http_request",
            method=request.method, path=request.url.path,
            status_code=response.status_code,
            duration_ms=round((time.monotonic() - start) * 1000, 2),
        )
        return response
    finally:
        request_id_var.reset(token)


def _table_map() -> dict:
    """logical table name -> physical Spark view name. No auth/tenants
    here, so the two are the same name; kept as a map (not just a set)
    since agent/planner.py and core/sql_validator.py are written generically
    against a logical->physical mapping."""
    return {table_name: table_name for table_name in storage.get_uploads()}


def _rehydrate_from_storage():
    """
    Runs once at process startup. Re-registers every previously uploaded
    table (recorded in `storage`) into this fresh Spark session, so a
    restart doesn't silently drop everyone's data — as long as the CSV
    files and the SQLite db both live on a persistent volume/disk.
    """
    rows = storage.get_all_uploads()
    for table_name, file_path in rows:
        if os.path.exists(file_path):
            agent.spark_engine.register_file(file_path, table_name)
            log_event(logger, "rehydrate_table", table_name=table_name)
        else:
            log_event(
                logger, "rehydrate_skipped_missing_file", level=logging.WARNING,
                table_name=table_name, file_path=file_path,
            )
    log_event(logger, "rehydrate_complete", tables_restored=len(rows))


_rehydrate_from_storage()


@app.get("/health")
def health():
    """Cheap liveness/readiness check for uptime monitors and Render's health check."""
    try:
        agent.spark_engine.spark.catalog.listTables()
        spark_ok = True
    except Exception:
        spark_ok = False
    return {"status": "ok" if spark_ok else "degraded", "spark": spark_ok}


@app.post("/analyze")
async def analyze(query: str = Form(...), session_id: str = Form(None)):
    _enforce_rate_limit()
    if not session_id:
        session_id = str(uuid.uuid4())

    # Tables are registered (and cached in memory, if small enough) once at
    # upload time in /upload_csv (or at startup via _rehydrate_from_storage)
    # and live for the life of this process's SparkSession, so /analyze just
    # looks up the already-registered names instead of re-reading the file
    # off disk on every request.
    table_map = _table_map()

    history = storage.get_history(session_id)

    try:
        with timed(logger, "analyze", session_id=session_id, table_count=len(table_map)) as t:
            result = await agent.run_agentic_loop(query, table_map, conversation_history=history, cache=storage)
            sql_query = agent.last_sql
            reasoning = agent.last_reasoning
            t["sql_query"] = sql_query
            t["result_rows"] = len(result) if hasattr(result, "__len__") else None
    except RuntimeError as e:
        # generate_sql() raises RuntimeError once it's exhausted its own
        # retries (bad API key, Gemini outage, etc.) — without this, that
        # propagates as an opaque 500 with no body instead of a clean,
        # actionable error.
        raise HTTPException(status_code=502, detail=f"LLM request failed: {e}")

    # Persist this turn for session continuity across requests and restarts
    storage.append_history(
        session_id,
        question=query,
        sql=sql_query,
        result=str(result),
        timestamp=datetime.datetime.now().isoformat(),
    )

    # Convert pandas dataframe to dict for JSON serialization. NaN/NaT
    # (real nulls in the source data, or produced by a malformed/short CSV
    # row) must become JSON `null`, not literal NaN — Starlette's default
    # JSONResponse encoder rejects NaN outright (ValueError: "Out of range
    # float values are not JSON compliant"), crashing the whole response
    # instead of returning the row with a null in that cell. Routing
    # through pandas' own to_json (rather than .where(pd.notnull(...), None))
    # is what actually guarantees this: newer pandas versions give CSV
    # string columns a dedicated string dtype where .where(..., None) can
    # leave NaN in place instead of coercing to Python None, but to_json
    # handles NaN -> null correctly regardless of column dtype.
    if hasattr(result, 'to_dict'):
        result_dict = json.loads(result.to_json(orient='records'))
    else:
        result_dict = str(result)

    return {
        "result": result_dict,
        "sql_query": sql_query,
        "reasoning": reasoning,
        "session_id": session_id,
        "result_type": "dataframe" if hasattr(result, 'to_dict') else "text"
    }


class _UploadTooLarge(Exception):
    def __init__(self, bytes_received: int):
        self.bytes_received = bytes_received


def _stream_upload_to_disk(file_obj, file_path: str, max_bytes: int) -> int:
    """
    Sync helper, run via asyncio.to_thread from the async /upload_csv route
    below so this blocking file I/O doesn't tie up the event loop for the
    whole upload. Streams in fixed chunks instead of reading the entire
    upload into memory at once — for a multi-GB file that's a multi-GB
    allocation and an easy way to OOM the process. Raises _UploadTooLarge
    (with cleanup) if the size cap is exceeded mid-stream.
    """
    total_bytes = 0
    try:
        with open(file_path, "wb") as f:
            while True:
                chunk = file_obj.read(_UPLOAD_CHUNK_SIZE)
                if not chunk:
                    break
                total_bytes += len(chunk)
                if total_bytes > max_bytes:
                    raise _UploadTooLarge(total_bytes)
                f.write(chunk)
    except _UploadTooLarge:
        if os.path.exists(file_path):
            os.remove(file_path)
        raise
    return total_bytes


@app.post("/upload_csv")
async def upload_csv(file: UploadFile = File(...), table_name: str = Form(...)):
    if not _VALID_TABLE_NAME.match(table_name):
        raise HTTPException(
            status_code=400,
            detail="table_name must start with a letter or underscore and contain only letters, digits, or underscores.",
        )

    ext = os.path.splitext(file.filename or "")[1].lower()
    if ext not in SparkExecutionEngine.SUPPORTED_EXTENSIONS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported file type {ext!r}. Supported: {', '.join(sorted(SparkExecutionEngine.SUPPORTED_EXTENSIONS))}",
        )

    _enforce_rate_limit()
    previous_file_path = storage.get_uploads().get(table_name)

    file_id = str(uuid.uuid4())
    file_path = os.path.join(PERSIST_DIR, f"{file_id}_{table_name}{ext}")

    try:
        total_bytes = await asyncio.to_thread(_stream_upload_to_disk, file.file, file_path, _MAX_UPLOAD_BYTES)
    except _UploadTooLarge as e:
        log_event(
            logger, "csv_upload_rejected_too_large", level=logging.WARNING,
            table_name=table_name, bytes_received=e.bytes_received,
        )
        raise HTTPException(status_code=413, detail=f"File exceeds max upload size of {settings.max_upload_mb} MB.")

    with timed(
        logger, "csv_register",
        table_name=table_name, size_mb=round(total_bytes / (1024 * 1024), 2),
    ):
        await asyncio.to_thread(agent.spark_engine.register_file, file_path, table_name)

    storage.record_upload(table_name, file_path, uploaded_at=datetime.datetime.now().isoformat())
    # This table's data just changed -- any cached answers keyed on question
    # text alone are no longer trustworthy.
    storage.invalidate_cache()

    # Clean up the previous physical file on re-upload of the same table
    # name — otherwise every re-upload leaves the old copy orphaned on disk
    # forever, silently filling it up.
    if previous_file_path and previous_file_path != file_path and os.path.exists(previous_file_path):
        os.remove(previous_file_path)
        log_event(logger, "csv_old_version_removed", table_name=table_name)

    return {"status": f"File uploaded and registered as table '{table_name}'", "file_path": file_path}


@app.get("/schema")
def get_schema():
    return {"schema": agent.spark_engine.get_schema(_table_map())}


@app.get("/session/{session_id}")
def get_session_history(session_id: str):
    return {"history": storage.get_history(session_id)}
