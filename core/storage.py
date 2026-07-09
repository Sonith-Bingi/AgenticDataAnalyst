import sqlite3
import threading
from contextlib import contextmanager


class Storage:
    """
    SQLite-backed persistence for uploads, session history, and the query
    cache. Survives an API process restart as long as `db_path` and the
    uploaded files' directory live on a persistent volume/disk — previously
    both lived in plain in-process dicts and were lost on every restart or
    redeploy, silently contradicting the "session continuity" the app
    advertises.
    """

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.Lock()
        self._init_schema()

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.db_path)
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _init_schema(self):
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS uploads (
                    table_name TEXT NOT NULL PRIMARY KEY,
                    file_path TEXT NOT NULL,
                    uploaded_at TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS session_history (
                    session_id TEXT NOT NULL,
                    question TEXT NOT NULL,
                    sql TEXT,
                    result TEXT,
                    timestamp TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_session_history_lookup
                ON session_history (session_id, timestamp)
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS query_cache (
                    question_key TEXT NOT NULL PRIMARY KEY,
                    sql TEXT NOT NULL,
                    reasoning TEXT,
                    result_json TEXT NOT NULL,
                    cached_at TEXT NOT NULL
                )
            """)

    def record_upload(self, table_name: str, file_path: str, uploaded_at: str):
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO uploads (table_name, file_path, uploaded_at) VALUES (?, ?, ?)",
                (table_name, file_path, uploaded_at),
            )

    def get_uploads(self) -> dict:
        """Returns {table_name: file_path} for every registered table."""
        with self._connect() as conn:
            rows = conn.execute("SELECT table_name, file_path FROM uploads").fetchall()
        return dict(rows)

    def get_all_uploads(self):
        """
        Returns every (table_name, file_path) row, used once at process
        startup to re-register all previously uploaded tables into a fresh
        Spark session without requiring anyone to re-upload.
        """
        with self._connect() as conn:
            return conn.execute("SELECT table_name, file_path FROM uploads").fetchall()

    def append_history(self, session_id: str, question: str, sql, result: str, timestamp: str):
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO session_history (session_id, question, sql, result, timestamp) "
                "VALUES (?, ?, ?, ?, ?)",
                (session_id, question, sql, result, timestamp),
            )

    def get_history(self, session_id: str) -> list:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT question, sql, result, timestamp FROM session_history "
                "WHERE session_id = ? ORDER BY timestamp",
                (session_id,),
            ).fetchall()
        return [
            {"question": q, "sql": sql, "result": result, "timestamp": ts}
            for q, sql, result, ts in rows
        ]

    def get_cached_result(self, question_key: str):
        """
        Returns {"sql", "reasoning", "result_json"} for an exact-normalized-
        text cache hit, or None. Not semantic/embedding-based similarity —
        just a normalized-text match, so it only helps on literal repeat
        questions, not paraphrases.
        """
        with self._connect() as conn:
            row = conn.execute(
                "SELECT sql, reasoning, result_json FROM query_cache WHERE question_key = ?",
                (question_key,),
            ).fetchone()
        if row is None:
            return None
        sql, reasoning, result_json = row
        return {"sql": sql, "reasoning": reasoning, "result_json": result_json}

    def set_cached_result(self, question_key: str, sql: str, reasoning, result_json: str, cached_at: str):
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO query_cache (question_key, sql, reasoning, result_json, cached_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (question_key, sql, reasoning, result_json, cached_at),
            )

    def invalidate_cache(self):
        """Call whenever any table's data changes (upload/re-upload) — a
        cached answer keyed only on question text would otherwise silently
        go stale if the underlying data changed without the question
        changing."""
        with self._lock, self._connect() as conn:
            conn.execute("DELETE FROM query_cache")
