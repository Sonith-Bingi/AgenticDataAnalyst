import os
from typing import Optional
from pydantic_settings import BaseSettings
from pydantic import ConfigDict, Field

class Settings(BaseSettings):
    # "gemini" or "groq" — selects which client agent/planner.py builds via
    # core.llm_client.build_llm_client(). Both implement the same
    # generate_sql(messages) -> (parsed, raw_text) interface.
    llm_provider: str = "gemini"
    # .strip() guards against a trailing newline/space from a copy-pasted
    # env var value on a host's dashboard -- httpx raises LocalProtocolError
    # ("Illegal header value") building the Authorization header from a key
    # like that, which otherwise crashes every request with a raw 500
    # instead of a clean "invalid key" error.
    gemini_api_key: str = Field(default_factory=lambda: os.getenv("GEMINI_API_KEY", "").strip())
    groq_api_key: str = Field(default_factory=lambda: os.getenv("GROQ_API_KEY", "").strip())
    # strict:true JSON-schema enforcement (matching Gemini's guaranteed
    # responseSchema behavior) is currently only supported by these two
    # Groq models; switching to another model means relaxing `strict` in
    # core.llm_client.GroqClient.
    groq_model: str = "openai/gpt-oss-20b"
    spark_master: str = "local[*]"
    spark_app_name: str = "AgenticDataPipeline"
    spark_memory: str = "2g"
    # Local single-node Spark with small CSV-sized data doesn't need the
    # 200-partition default meant for distributed clusters; a small number
    # cuts scheduling overhead per query substantially.
    spark_shuffle_partitions: int = 8
    model_version: str = "gemini-2.5-pro"
    max_sql_attempts: int = 3
    max_result_rows: int = 1000
    # SQLite file for uploads + session history. Mount this path (and
    # PERSIST_DIR in api/server.py) on a persistent volume/disk to survive
    # process restarts; otherwise it's recreated fresh each time, same as
    # today's in-memory dicts.
    storage_db_path: str = "agentic_data_analyst.db"
    # Uploads are streamed to disk in chunks and rejected once they exceed
    # this size, so a single upload can't exhaust disk or memory.
    max_upload_mb: int = 500
    # Only force a CSV fully into Spark's in-memory cache if it's under this
    # size; larger files stay as an on-demand (uncached) view instead, since
    # caching an arbitrarily large file can cause more memory pressure than
    # the caching optimization saves.
    spark_cache_max_mb: int = 200
    # Spark's inferSchema does a full extra pass over the file to guess
    # column types. For very large CSVs, set this below 1.0 to sample only a
    # fraction of rows for type inference (trades some accuracy for speed).
    # None preserves the default full-scan behavior.
    csv_schema_sample_ratio: Optional[float] = None
    # Sliding-window rate limit applied to /analyze and /upload_csv — the
    # two resource-heavy endpoints (LLM calls, Spark, disk I/O). A single
    # shared budget for the whole deployment (there's no per-user identity
    # here), so a runaway client can't burn through the LLM API budget
    # unchecked.
    rate_limit_requests: int = 20
    rate_limit_window_seconds: float = 60.0
    # Caches (question -> SQL + result) for standalone questions only (no
    # conversation history), normalized on whitespace/case. Invalidated
    # whenever any table is uploaded/re-uploaded, so a cached answer can't
    # silently go stale against changed data.
    enable_query_cache: bool = True

    def __init__(self, **data):
        # Explicit overrides for env vars that had case-sensitivity issues
        # on Render in the past (see git history) — belt-and-suspenders on
        # top of BaseSettings' own env reading.
        if "gemini_api_key" not in data:
            gemini_key = os.getenv("GEMINI_API_KEY")
            if gemini_key:
                data["gemini_api_key"] = gemini_key.strip()
        if "groq_api_key" not in data:
            groq_key = os.getenv("GROQ_API_KEY")
            if groq_key:
                data["groq_api_key"] = groq_key.strip()
        super().__init__(**data)

    model_config = ConfigDict(env_file=".env")
