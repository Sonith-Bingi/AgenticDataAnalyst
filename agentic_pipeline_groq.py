import os
import sys
import time
import re
import logging
import subprocess
import tempfile
import requests
import json
from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel, ValidationError
from tenacity import retry, stop_after_attempt, wait_exponential
from core.semantic_cache import SemanticCache
from pyspark.sql import SparkSession

# ============================================================================
# PYDANTIC MODELS (Module-level, not redefined in loops)
# ============================================================================
class GeminiPart(BaseModel):
    text: str

class GeminiContent(BaseModel):
    parts: List[GeminiPart]
    role: Optional[str]

class GeminiCandidate(BaseModel):
    content: GeminiContent
    finishReason: Optional[str]
    index: Optional[int]

class GeminiResponse(BaseModel):
    candidates: List[GeminiCandidate]

# ============================================================================


# ============================================================================
# LOGGING CONFIGURATION
# ============================================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("agentic_pipeline.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("agentic_pipeline")

# Observability: Structured event logging
def log_event(event_type, details):
    logger.info(json.dumps({
        "timestamp": datetime.utcnow().isoformat(),
        "event_type": event_type,
        "details": details
    }))

# ============================================================================
# GLOBAL SPARK SESSION (Dependency Injection Pattern)
# ============================================================================
# Initialized once at startup, reused for all queries (millisecond performance)
global_spark_session = None

def init_spark_and_register_tables():
    """
    Initialize Spark session once at startup.
    Registers all CSV files as temporary views.
    
    Returns:
        SparkSession: Global Spark session for query execution
    """
    spark = SparkSession.builder \
        .appName("AgenticDataPipeline") \
        .master("local[*]") \
        .config("spark.driver.memory", "4g") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()
    
    csv_env_path = os.environ.get("AGENTIC_CSV_PATH")
    if csv_env_path and os.path.exists(csv_env_path):
        csv_path = csv_env_path
        logger.info(f"Loading CSV from AGENTIC_CSV_PATH: {csv_path}")
    else:
        csv_path = os.path.join(os.path.dirname(__file__), "users.csv")
        logger.info(f"Loading CSV from default path: {csv_path}")
    
    df = spark.read.csv(csv_path, header=True, inferSchema=True)
    df.createOrReplaceTempView("users")
    logger.info("Spark session initialized and CSV data loaded (reused for all queries).")
    log_event("spark_initialization", {"mode": "singleton", "reuse_optimization": True})
    return spark

# 3. Define Tools
def get_database_schema(spark) -> str:
    """
    Returns the schema of the available tables in the database.
    
    Args:
        spark: Active SparkSession
        
    Returns:
        Formatted string with table schemas
    """
    schema_info = []
    for table in spark.catalog.listTables():
        df_table = spark.table(table.name)
        dtypes = ", ".join([f"{f.name} ({f.dataType})" for f in df_table.schema.fields])
        schema_info.append(f"Table: {table.name} | Columns: {dtypes}")
    return "\n".join(schema_info)

def execute_spark_sql(spark, query: str) -> str:
    """
    Executes a read-only Spark SQL query safely through a validation wrapper.
    - Prevents INSERT, UPDATE, DELETE, DROP, ALTER, TRUNCATE operations
    - Returns error message if dangerous keywords detected
    - Passes validated query to spark.sql()
    
    Args:
        spark: Active SparkSession
        query: SQL query to execute
        
    Returns:
        Pandas dataframe as string or error message
    """
    log_event("sql_execution_attempt", {"query": query[:100]})
    try:
        upper_query = query.upper()
        dangerous_keywords = ["INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "TRUNCATE"]
        if any(keyword in upper_query for keyword in dangerous_keywords):
            log_event("sql_rejected", {"query": query, "reason": "dangerous keyword"})
            raise ValueError("Only SELECT queries are allowed for data analysis.")
        
        result_df = spark.sql(query)
        pandas_df = result_df.limit(100).toPandas()
        log_event("sql_execution_success", {"query": query[:100], "row_count": len(pandas_df)})
        return pandas_df
        
    except ValueError as ve:
        log_event("sql_rejected", {"query": query, "reason": str(ve)})
        raise ve
    except Exception as e:
        log_event("sql_execution_error", {"query": query[:100], "error": str(e)})
        raise e

# ============================================================================
# GEMINI API INTEGRATION (with retry logic and timeouts)
# ============================================================================
@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    reraise=True
)
def gemini_chat(system_instruction, user_query, message_history=None):
    """
    Chat with Gemini API with exponential backoff retry logic and conversational memory.
    
    Args:
        system_instruction: System-level instructions (passed as systemInstruction parameter)
        user_query: Current user question
        message_history: List of previous messages with roles ("user" or "model")
                        Maintains conversation context for intelligent error recovery
    
    Returns:
        tuple: (response_text, updated_message_history)
    
    Retries up to 3 times on transient failures (429, 503, timeout).
    """
    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        log_event("gemini_api_missing_key", {})
        raise ValueError("GEMINI_API_KEY environment variable not set")
    
    url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-pro:generateContent"
    headers = {"x-goog-api-key": api_key, "Content-Type": "application/json"}
    
    # Initialize message history if not provided
    if message_history is None:
        message_history = []
    else:
        # Create a copy to avoid mutating the original
        message_history = list(message_history)
    
    # Append current user query to conversation history
    message_history.append({
        "role": "user",
        "parts": [{"text": user_query}]
    })
    
    # Build payload with systemInstruction (official Google parameter for system prompts)
    payload = {
        "systemInstruction": {
            "parts": [{"text": system_instruction}]
        },
        "contents": message_history
    }
    
    try:
        # 15-second timeout to prevent indefinite hangs
        response = requests.post(url, json=payload, headers=headers, timeout=15)
        log_event("gemini_api_response", {
            "status_code": response.status_code,
            "message_history_length": len(message_history),
            "conversation_turns": len([m for m in message_history if m["role"] == "user"])
        })
        
        if response.status_code == 429:
            log_event("gemini_api_rate_limited", {"status_code": 429})
            raise Exception("Rate limited by Gemini API (429), retrying with backoff")
        
        if response.status_code == 503:
            log_event("gemini_api_service_unavailable", {"status_code": 503})
            raise Exception("Gemini API service unavailable (503), retrying")
        
        if response.status_code != 200:
            log_event("gemini_api_error", {"status_code": response.status_code, "response": response.text[:500]})
            return f"Gemini API error: {response.status_code} - {response.text[:200]}", message_history
        
        resp_json = response.json()
        gemini_resp = GeminiResponse(**resp_json)
        text = gemini_resp.candidates[0].content.parts[0].text
        
        # Append model response to conversation history for future context
        message_history.append({
            "role": "model",
            "parts": [{"text": text}]
        })
        
        log_event("gemini_api_success", {
            "text_length": len(text),
            "total_conversation_history": len(message_history)
        })
        return text, message_history  # Return both response and updated history
        
    except requests.exceptions.Timeout:
        log_event("gemini_api_timeout", {"timeout_seconds": 15})
        raise Exception("Gemini API request timeout (15s), retrying")
    except (ValidationError, KeyError, IndexError) as e:
        log_event("gemini_api_validation_error", {"error": str(e)})
        raise ValueError(f"Gemini API response format error: {e}")
    except Exception as e:
        log_event("gemini_api_exception", {"error": str(e)})
        raise

# 5. Agentic Pipeline
def run_pipeline(spark, user_query: str, conversation_history=None):
    """
    Execute the agentic pipeline: interpret query, generate SQL, execute, and fix errors.
    
    Args:
        spark: Injected SparkSession (initialized once at startup via dependency injection).
               This singleton pattern enables millisecond query execution without JVM overhead.
        user_query: Natural language question to process
        conversation_history: List of previous conversation turns for context-aware error recovery.
                             LLM recalls what it tried before and why it failed.
    
    Returns:
        str: Final pandas DataFrame as formatted string
    """
    if conversation_history is None:
        conversation_history = []
    else:
        conversation_history = list(conversation_history)
    
    # Dynamically extract schema for ALL tables
    schema_info = []
    join_suggestions = []
    tables = [t.name for t in spark.catalog.listTables()]
    for table in tables:
        df_table = spark.table(table)
        columns = [f.name for f in df_table.schema.fields]
        schema_info.append(f"Table: {table} | Columns: {', '.join(columns)}")
    # Suggest join keys if possible (simple heuristic: columns with same name)
    if len(tables) > 1:
        col_map = {t: set([f.name for f in spark.table(t).schema.fields]) for t in tables}
        for t1 in tables:
            for t2 in tables:
                if t1 != t2:
                    common = col_map[t1] & col_map[t2]
                    if common:
                        join_suggestions.append(f"Possible join between {t1} and {t2} on columns: {', '.join(common)}")
    schema_str = "\n".join(schema_info)
    join_str = "\n".join(join_suggestions)
    system_prompt = f"""
You are an expert data analyst and SQL expert. You have access to the following tables:
{schema_str}
{join_str if join_str else ''}

When answering, always:
- Write the best possible SQL query (using JOINs if needed) to answer the user's question.
- Only use columns and tables that exist.
- If a join is needed, infer the correct join keys from column names and context.
- If a chart is requested, provide Python code (matplotlib/seaborn) that saves the chart as 'output_chart.png'.
- Return a markdown report with:
    - Summary of the data and reasoning
    - The SQL query used
    - The actual answer/value for the question (e.g., total count, statistics, etc.)
    - Python code for chart (if needed)
    - Reference to the image: ![Chart](output_chart.png)
Do not call any tools. Write all code as plain text.
"""
    # Semantic cache integration
    cache = SemanticCache()
    cached_result = cache.get(user_query, schema_str)
    if cached_result:
        log_event("semantic_cache_hit", {"user_query": user_query})
        return cached_result
    
    log_event("pipeline_start", {
        "user_query": user_query,
        "conversation_history_length": len(conversation_history)
    })
    
    prompt = system_prompt + "\n\nReturn ONLY the SQL query you would use to answer the user's question. Do not answer the question, do not explain, just output the SQL query in a code block."
    
    # First SQL generation with conversation history
    sql_response, conversation_history = gemini_chat(prompt, user_query, conversation_history)
    log_event("gemini_sql_response", {
        "response": sql_response,
        "conversation_history_length": len(conversation_history)
    })
    
    sql_match = re.search(r"```sql\s*([\s\S]+?)```", sql_response)
    if sql_match:
        sql = sql_match.group(1).strip()
        log_event("sql_extracted", {"sql": sql})
        try:
            pandas_df = execute_spark_sql(spark, sql)
            if pandas_df.empty:
                log_event("empty_result", {"sql": sql})
                return "No data found for your query."
            answer_table = pandas_df.to_markdown(index=False)
            log_event("sql_execution_success", {"sql": sql, "row_count": len(pandas_df)})
            markdown = f"""
# Data Query Report

## Summary
SQL generated by Gemini for your question:
```sql
{sql}
```

## Answer
{answer_table}
"""
            log_event("pipeline_success", {"user_query": user_query, "sql": sql})
            cache.set(user_query, schema_str, markdown)
            return markdown
        except Exception as e:
            # True agentic loop: Feed actual error message to Gemini for intelligent retry
            # WITH FULL CONVERSATION CONTEXT (systemInstruction + message history)
            error_msg = str(e)
            log_event("sql_execution_error", {"sql": sql, "error": error_msg})
            
            # Attempt intelligent retry with actual error context and conversation memory
            retry_count = 0
            max_retries = 2
            
            while retry_count < max_retries:
                retry_count += 1
                log_event("agentic_retry_attempt", {
                    "attempt": retry_count,
                    "original_error": error_msg,
                    "sql": sql[:100],
                    "conversation_history_length": len(conversation_history)
                })
                
                # Feed actual error back to Gemini for context-aware fix
                # WITH FULL CONVERSATION CONTEXT - LLM now knows what it tried before
                error_context = f"""
The previous SQL query failed with this error:
{error_msg}

Original query:
{sql}

Please generate a corrected SQL query that:
1. Avoids the error that occurred
2. Still answers the user's question: {user_query}
3. Uses only valid Spark SQL syntax
4. Does not use advanced features like PERCENTILE_CONT, WITHIN GROUP, etc.

Return ONLY the corrected SQL query in a code block.
"""
                try:
                    # Pass conversation history to maintain context awareness
                    retry_sql_response, conversation_history = gemini_chat(
                        system_prompt + "\n\n" + error_context, 
                        user_query, 
                        conversation_history
                    )
                    log_event("gemini_agentic_retry_response", {
                        "response": retry_sql_response[:200],
                        "conversation_history_length": len(conversation_history)
                    })
                    
                    retry_sql_match = re.search(r"```sql\s*([\s\S]+?)```", retry_sql_response)
                    if retry_sql_match:
                        retry_sql = retry_sql_match.group(1).strip()
                        try:
                            pandas_df = execute_spark_sql(spark, retry_sql)
                            if pandas_df.empty:
                                log_event("empty_result_after_retry", {"sql": retry_sql, "attempt": retry_count})
                                # On empty results, try one more time with LIKE matching hint
                                if retry_count == 1:
                                    continue
                                return "No data found for your query after retry attempts."
                            
                            answer_table = pandas_df.to_markdown(index=False)
                            log_event("sql_execution_success_after_retry", {
                                "sql": retry_sql[:100],
                                "row_count": len(pandas_df),
                                "attempt": retry_count
                            })
                            
                            markdown = f"""
# Data Query Report

## Summary
SQL query was corrected after {retry_count} retry attempt(s):

Original error:
```
{error_msg}
```

Corrected SQL:
```sql
{retry_sql}
```

## Answer
{answer_table}
"""
                            log_event("pipeline_success_after_agentic_retry", {
                                "user_query": user_query,
                                "retries": retry_count
                            })
                            cache.set(user_query, schema_str, markdown)
                            return markdown
                            
                        except Exception as retry_error:
                            error_msg = str(retry_error)
                            log_event("agentic_retry_error", {
                                "attempt": retry_count,
                                "sql": retry_sql[:100],
                                "error": error_msg
                            })
                            if retry_count < max_retries:
                                continue
                            else:
                                return f"""
# Query Failed After Multiple Attempts

## Original User Question
{user_query}

## Attempted SQL Queries
1. First attempt: {sql[:200]}...
2. Retry attempt: {retry_sql[:200]}...

## Final Error
{error_msg}

Please rephrase your question or check that the referenced tables and columns exist.
"""
                    else:
                        log_event("agentic_retry_extraction_failed", {"response": retry_sql_response[:200]})
                        
                except Exception as gemini_error:
                    log_event("agentic_gemini_error", {"error": str(gemini_error), "attempt": retry_count})
                    if retry_count >= max_retries:
                        return f"""
# Query Failed - Gemini API Error

Unable to generate corrected SQL after {max_retries} attempts.

Original error: {error_msg}
Gemini error: {str(gemini_error)}

Please try a simpler query or check table/column names.
"""
            
            # Fallback if all retries exhausted
            return f"""
# Query Failed After {max_retries} Retry Attempts

## Original SQL
{sql}

## Error
{error_msg}

Please verify:
- Table names exist and are spelled correctly
- Column names exist and are spelled correctly
- SQL syntax is valid for Spark SQL
"""
    log_event("sql_code_block_not_found", {"response": sql_response})
    return gemini_chat(system_prompt, user_query)

# User feedback collection
def collect_user_feedback(report):
    print("\n---\nPlease provide feedback on the report above.")
    feedback = input("Was the answer correct and helpful? (yes/no): ")
    comments = input("Any additional comments or suggestions? ")
    log_event("user_feedback", {"feedback": feedback, "comments": comments, "report": report})
    print("Thank you for your feedback!")

# 6. Execution
if __name__ == "__main__":
    
    if not os.environ.get("GEMINI_API_KEY"):
        print("Please set your GEMINI_API_KEY environment variable.")
        exit(1)
    
    # DEPENDENCY INJECTION: Boot Spark once at startup
    # This singleton pattern enables millisecond query execution
    # instead of spinning up a new Java JVM for every question
    global_spark_session = init_spark_and_register_tables()
    log_event("main_spark_initialized", {"pattern": "dependency_injection", "mode": "singleton"})
    
    # Initialize empty conversation history for the session
    # This will be populated as the LLM makes queries and receives errors
    conversation_history = []
    
    import sys
    if len(sys.argv) > 1:
        question = " ".join(sys.argv[1:])
    else:
        question = "How many people survived in the users table?"
    
    # Pass the injected Spark session and conversation history to the pipeline
    # The LLM now maintains full context of what it tried before
    final_report = run_pipeline(global_spark_session, question, conversation_history)
    
    print("\n" + "="*50 + "\nFINAL REPORT\n" + "="*50)
    print(final_report)
    collect_user_feedback(final_report)
