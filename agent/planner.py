import asyncio
import datetime
import json
import logging
import time
import pandas as pd
from core.llm_client import build_llm_client
from core.spark_engine import SparkExecutionEngine
from core.sql_validator import SQLValidator
from core.observability import log_event
from config import Settings

class DataAnalystAgent:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.llm = build_llm_client(settings)
        self.spark_engine = SparkExecutionEngine(settings)
        self.logger = logging.getLogger(__name__)
        self.last_sql = None
        self.last_reasoning = None

    async def run_agentic_loop(self, user_query, table_map, conversation_history=None, tenant_id=None, cache=None):
        """
        `table_map` is the caller's own logical_name -> physical_table_name
        mapping (tenant-scoped). Generated SQL may only reference tables in
        this map; SQLValidator rejects and asks the LLM to retry otherwise.

        `cache` (a core.storage.Storage instance) and `tenant_id` are
        optional — pass both to enable the exact-text query cache. Only
        consulted for standalone questions (no conversation_history): a
        cached answer keyed on question text alone would be wrong for a
        contextual follow-up like "now just show me the top one".

        Async so the event loop stays free during the two genuinely slow
        blocking calls per attempt: the LLM's network round-trip (awaited
        directly — core.llm_client uses httpx.AsyncClient) and Spark's SQL
        execution (offloaded via asyncio.to_thread, since PySpark's driver
        API has no native async support). Fast, small operations — schema
        lookups against Spark's already-resident catalog metadata, and the
        SQLite-backed cache reads/writes — are left as plain synchronous
        calls; thread-pool submission has its own overhead that isn't worth
        paying for calls that are already sub-millisecond.
        """
        # Reset per-call state so a failed attempt doesn't report stale
        # sql/reasoning left over from this agent's previous successful call.
        self.last_sql = None
        self.last_reasoning = None

        if not table_map:
            return "No tables have been uploaded yet. Upload a CSV before asking questions."

        use_cache = (
            cache is not None and tenant_id is not None
            and self.settings.enable_query_cache and not conversation_history
        )
        question_key = " ".join(user_query.strip().lower().split()) if use_cache else None
        if use_cache:
            cached = cache.get_cached_result(tenant_id, question_key)
            if cached is not None:
                log_event(self.logger, "query_cache_hit", tenant_id=tenant_id)
                self.last_sql = cached["sql"]
                self.last_reasoning = cached["reasoning"]
                return pd.DataFrame(json.loads(cached["result_json"]))
            log_event(self.logger, "query_cache_miss", tenant_id=tenant_id)

        schema_context = self.spark_engine.get_schema(table_map)
        # Combine system instructions with user query (Gemini doesn't support 'system' role)
        system_message = f"""You are an expert data analyst. Here is the schema:
{schema_context}

IMPORTANT DATA TYPE HANDLING:
- Some columns may have data type mismatches (e.g., AlbumId stored as STRING in some tables)
- ALWAYS use TRY_CAST() instead of CAST() when converting data types in JOIN conditions
- Example: TRY_CAST(column AS INTEGER) instead of CAST(column AS INTEGER)
- This prevents errors when encountering malformed data and returns NULL for invalid values"""

        # Build conversation context from history
        conversation_context = ""
        if conversation_history:
            conversation_context = "\n\nPrevious conversation context:\n"
            for prev in conversation_history[-3:]:  # Include last 3 queries for context
                conversation_context += f"- Q: {prev.get('question', prev.get('query', ''))}\n"
                if 'sql' in prev:
                    conversation_context += f"  SQL: {prev['sql']}\n"

        combined_query = f"{system_message}{conversation_context}\n\nUser Query: {user_query}\n\nGenerate a SQL query to answer this question. When referring to previous queries, maintain the same filters and context."
        # Neutral {"role", "content"} shape — core.llm_client translates it
        # into whichever provider's own wire format is configured.
        history = [
            {"role": "user", "content": combined_query}
        ]
        for attempt in range(self.settings.max_sql_attempts):
            gen_start = time.monotonic()
            parsed, raw_text = await self.llm.generate_sql(history)
            log_event(
                self.logger, "sql_generation_attempt",
                attempt=attempt + 1, duration_ms=round((time.monotonic() - gen_start) * 1000, 2),
            )
            raw_sql = parsed.get("sql", "")
            try:
                sql = SQLValidator.validate_and_qualify(
                    raw_sql, table_map, max_rows=self.settings.max_result_rows
                )
            except ValueError as e:
                log_event(
                    self.logger, "sql_validation_rejected", level=logging.WARNING,
                    attempt=attempt + 1, reason=str(e),
                )
                history.append({"role": "assistant", "content": raw_text})
                history.append({"role": "user", "content": f"Validation Error: {e}. Generate a corrected, read-only SQL query using only the listed tables."})
                continue
            try:
                exec_start = time.monotonic()
                df = await asyncio.to_thread(self.spark_engine.execute_sql, sql)
                pandas_df = await asyncio.to_thread(df.toPandas)
                exec_duration_ms = round((time.monotonic() - exec_start) * 1000, 2)

                # Check if result is empty - retry with relaxed constraints
                if len(pandas_df) == 0 and attempt < self.settings.max_sql_attempts - 1:
                    log_event(
                        self.logger, "sql_execution_empty_result",
                        attempt=attempt + 1, duration_ms=exec_duration_ms,
                    )
                    retry_msg = (
                        "The query returned 0 rows. This might be because:\n"
                        "1. Names might have typos or partial matches (use LIKE '%name%' instead of exact match)\n"
                        "2. Artist/composer names might be comma-separated (e.g., 'Artist1, Artist2') - use LIKE to find partial matches\n"
                        "3. Text comparisons are case-sensitive - use LOWER() or UPPER() for case-insensitive matching\n"
                        "4. The data might use different formatting or spelling variations\n\n"
                        "Please retry the query with more flexible matching:\n"
                        "- Use LIKE '%keyword%' for partial text matches\n"
                        "- Use LOWER(column) LIKE LOWER('%keyword%') for case-insensitive matching\n"
                        "- Consider that artist names might be in comma-separated format"
                    )
                    history.append({"role": "assistant", "content": raw_text})
                    history.append({"role": "user", "content": retry_msg})
                    continue

                log_event(
                    self.logger, "sql_execution_success",
                    attempt=attempt + 1, duration_ms=exec_duration_ms, row_count=len(pandas_df),
                )
                # Store SQL + the LLM's own explanation for display in the API response
                self.last_sql = sql
                self.last_reasoning = parsed.get("reasoning")
                if use_cache:
                    cache.set_cached_result(
                        tenant_id, question_key, sql, self.last_reasoning,
                        pandas_df.to_json(orient="records"),
                        cached_at=datetime.datetime.now().isoformat(),
                    )
                return pandas_df
            except Exception as e:
                log_event(
                    self.logger, "sql_execution_failed", level=logging.WARNING,
                    attempt=attempt + 1, error=str(e),
                )
                error_msg = f"Spark SQL Error: {str(e)}. Please correct the SQL."
                history.append({"role": "assistant", "content": raw_text})
                history.append({"role": "user", "content": error_msg})
        log_event(self.logger, "sql_attempts_exhausted", level=logging.WARNING, max_attempts=self.settings.max_sql_attempts)
        return "Failed to generate valid SQL after 3 attempts."
