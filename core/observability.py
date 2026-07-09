import contextvars
import json
import logging
import time
import uuid

# Set once per HTTP request by the middleware in api/server.py, read
# automatically by RequestIdFilter so every log line emitted while handling
# that request — including calls several layers down in agent/planner.py or
# core/spark_engine.py — carries the same request_id without having to
# thread it through every function signature.
request_id_var = contextvars.ContextVar("request_id", default=None)

_RESERVED_LOG_RECORD_FIELDS = set(logging.LogRecord("", 0, "", 0, "", (), None).__dict__)


class RequestIdFilter(logging.Filter):
    def filter(self, record):
        record.request_id = request_id_var.get()
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        request_id = getattr(record, "request_id", None)
        if request_id:
            payload["request_id"] = request_id
        # Any field passed via logger.info(..., extra={...}) that isn't one
        # of the standard LogRecord attributes is app-supplied structured
        # context (tenant_id, duration_ms, event, etc.) — surface it.
        for key, value in record.__dict__.items():
            if key not in _RESERVED_LOG_RECORD_FIELDS and key != "request_id":
                payload[key] = value
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(level=logging.INFO):
    """
    Call once at process startup. Replaces the default logging setup with
    single-line JSON output so logs are greppable/filterable in whatever log
    viewer or drain the deployment uses (Render's log tail, `docker logs`,
    a hosted log aggregator, etc.) instead of being free-form text.
    """
    root = logging.getLogger()
    root.setLevel(level)
    root.handlers.clear()
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    handler.addFilter(RequestIdFilter())
    root.addHandler(handler)


def new_request_id() -> str:
    return uuid.uuid4().hex[:12]


def log_event(logger: logging.Logger, event: str, level=logging.INFO, **fields):
    """
    logger.info() with structured fields instead of an interpolated string,
    e.g. log_event(logger, "sql_execution_success", tenant_id=t, row_count=n,
    duration_ms=42.1) — machine-parseable, and the human-readable `message`
    in the JSON output is just the event name.
    """
    logger.log(level, event, extra=fields)


class timed:
    """
    Context manager that measures wall-clock duration and logs a structured
    event on exit, success or failure, e.g.:

        with timed(logger, "sql_execution", tenant_id=tenant_id) as t:
            df = spark_engine.execute_sql(sql)
            t["row_count"] = len(df)

    Fields assigned into the returned dict are included in the logged event
    alongside duration_ms and whether it raised.
    """

    def __init__(self, logger: logging.Logger, event: str, **fields):
        self.logger = logger
        self.event = event
        self.fields = fields

    def __enter__(self):
        self._start = time.monotonic()
        return self.fields

    def __exit__(self, exc_type, exc_val, exc_tb):
        duration_ms = round((time.monotonic() - self._start) * 1000, 2)
        if exc_type is not None:
            log_event(
                self.logger, f"{self.event}_failed", level=logging.WARNING,
                duration_ms=duration_ms, error=str(exc_val), **self.fields,
            )
        else:
            log_event(self.logger, f"{self.event}_success", duration_ms=duration_ms, **self.fields)
        return False
