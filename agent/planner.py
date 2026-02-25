import logging
from core.llm_client import LLMClient
from core.spark_engine import SparkExecutionEngine
from config import Settings

class DataAnalystAgent:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.llm = LLMClient(settings)
        self.spark_engine = SparkExecutionEngine(settings)
        self.logger = logging.getLogger(__name__)
        self.last_sql = None

    def run_agentic_loop(self, user_query, conversation_history=None):
        schema_context = self.spark_engine.get_schema()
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
        
        combined_query = f"{system_message}{conversation_context}\n\nUser Query: {user_query}\n\nGenerate a SQL query to answer this question. When referring to previous queries, maintain the same filters and context. Wrap the SQL in ```sql ``` blocks."
        history = [
            {"role": "user", "parts": [{"text": combined_query}]}
        ]
        for attempt in range(self.settings.max_sql_attempts):
            response_text = self.llm.chat(history)
            sql = self.extract_sql(response_text)
            if not self.is_safe_query(sql):
                history.append({"role": "user", "parts": [{"text": "Security Error: That query violates safety rules. Try again."}]})
                continue
            try:
                df = self.spark_engine.execute_sql(sql)
                pandas_df = df.toPandas()
                
                # Check if result is empty - retry with relaxed constraints
                if len(pandas_df) == 0 and attempt < self.settings.max_sql_attempts - 1:
                    self.logger.info(f"Query returned 0 rows. Retrying with relaxed constraints...")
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
                    history.append({"role": "model", "parts": [{"text": response_text}]})
                    history.append({"role": "user", "parts": [{"text": retry_msg}]})
                    continue
                
                # Store SQL query for display in API response
                self.last_sql = sql
                return pandas_df
            except Exception as e:
                self.logger.warning(f"Attempt {attempt+1} failed: {e}")
                error_msg = f"Spark SQL Error: {str(e)}. Please correct the SQL."
                history.append({"role": "model", "parts": [{"text": response_text}]})
                history.append({"role": "user", "parts": [{"text": error_msg}]})
        return "Failed to generate valid SQL after 3 attempts."

    def extract_sql(self, response_text):
        import re
        sql_match = re.search(r"```sql\s*([\s\S]+?)```", response_text)
        if sql_match:
            return sql_match.group(1).strip()
        return response_text.strip()

    def is_safe_query(self, sql):
        # Placeholder for sqlglot or advanced validation
        dangerous = ["INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "TRUNCATE", "GRANT"]
        upper = sql.upper()
        return not any(word in upper for word in dangerous)
