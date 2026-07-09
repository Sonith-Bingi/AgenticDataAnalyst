import os
import pathlib
import re
import streamlit as st
import tempfile
import time
import pandas as pd
import requests
from datetime import datetime

# Page configuration
st.set_page_config(
    page_title="Agentic Data Analyst",
    page_icon="▸",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Styling — only classes actually referenced in the markup below are kept
# here; a large block of unused CSS (badges, metric cards, message boxes,
# an auto-generated Streamlit class name that doesn't survive version
# upgrades) was removed rather than carried forward unused.
st.markdown("""
    <style>
    :root {
        --primary: #4338ca;
        --primary-light: #5b5fe8;
        --primary-dark: #312e81;
        --surface-secondary: #f8fafc;
        --border: #e2e8f0;
        --text-primary: #0f172a;
        --text-secondary: #475569;
        --text-tertiary: #64748b;
        --success: #10b981;
        --warning: #f59e0b;
        --error: #ef4444;
    }

    .main {
        padding-top: 1.5rem;
    }

    h1, h2, h3 {
        color: var(--text-primary);
        font-weight: 600;
        letter-spacing: -0.01em;
    }

    h1 { font-size: 2rem; margin-bottom: 0.25rem; }
    h2 { font-size: 1.5rem; margin-top: 1.5rem; margin-bottom: 1rem; }
    h3 { font-size: 1.125rem; margin-bottom: 0.75rem; }

    /* Tabs */
    .stTabs [data-baseweb="tab-list"] {
        gap: 1rem;
        border-bottom: 2px solid var(--border);
    }

    .stTabs [data-baseweb="tab-list"] button {
        font-size: 0.95rem;
        font-weight: 500;
        padding: 0.75rem 1rem;
        color: var(--text-secondary);
        background-color: transparent;
        border: none;
        border-bottom: 2px solid transparent;
        margin-bottom: -2px;
        transition: all 0.2s ease;
    }

    .stTabs [data-baseweb="tab-list"] button[aria-selected="true"] {
        color: var(--primary);
        border-bottom-color: var(--primary);
    }

    /* Buttons */
    .stButton > button {
        background-color: var(--primary) !important;
        color: #ffffff !important;
        border: none !important;
        border-radius: 0.5rem !important;
        font-weight: 500 !important;
        transition: all 0.2s ease !important;
    }

    .stButton > button:hover {
        background-color: var(--primary-dark) !important;
        box-shadow: 0 4px 6px rgba(79, 70, 229, 0.1) !important;
    }

    /* Subtitle under the main title */
    .subtitle {
        color: var(--text-secondary);
        font-size: 1rem;
        margin-bottom: 1rem;
        line-height: 1.6;
    }

    /* Connection status pill in the sidebar */
    .status-pill {
        display: inline-flex;
        align-items: center;
        gap: 0.4rem;
        padding: 0.3rem 0.7rem;
        border-radius: 999px;
        font-size: 0.8rem;
        font-weight: 500;
    }
    .status-ok { background-color: #d1fae5; color: #065f46; }
    .status-degraded { background-color: #fef3c7; color: #92400e; }
    .status-down { background-color: #fee2e2; color: #7f1d1d; }
    .status-unknown { background-color: #e2e8f0; color: #334155; }

    /* Footer */
    .footer {
        text-align: center;
        color: var(--text-tertiary);
        font-size: 0.8125rem;
        margin-top: 3rem;
        padding-top: 1.5rem;
        border-top: 1px solid var(--border);
    }
    </style>
""", unsafe_allow_html=True)

# Use localhost for local development, or set API_URL env var for deployment
API_URL = os.getenv("API_URL", "http://localhost:8000")
DEFAULT_TIMEOUT_SECONDS = 120
CONNECT_TIMEOUT_SECONDS = 10


def _api_unreachable_message(api_url: str) -> str:
    return (
        f"Cannot reach API at {api_url}. "
        "Set API_URL to your backend URL in Streamlit secrets or environment."
    )


def _sanitize_table_name(filename: str) -> str:
    """
    Derives a table_name from an uploaded filename that's guaranteed to
    satisfy the backend's `^[A-Za-z_][A-Za-z0-9_]*$` rule -- replacing
    spaces/hyphens alone (the old behavior) still let filenames like
    "2024 sales.csv" (leading digit) or "data (1).csv" (parens) through,
    which the API would then reject with a raw 400.
    """
    stem = pathlib.Path(filename).stem
    name = re.sub(r"[^A-Za-z0-9_]", "_", stem)
    if not name or not re.match(r"^[A-Za-z_]", name):
        name = f"t_{name}"
    return name


# ---------------------------------------------------------------------------
# Activity log — a client-side record of every request this session makes,
# shown in the Logs tab. Separate from the API's own structured JSON logs
# (core/observability.py), which live server-side and aren't visible here.
# ---------------------------------------------------------------------------
def log_event(level: str, message: str, details: dict = None):
    st.session_state.activity_log.insert(0, {
        "timestamp": datetime.now().strftime("%H:%M:%S"),
        "level": level,  # "info" | "success" | "warning" | "error"
        "message": message,
        "details": details or {},
    })
    st.session_state.activity_log = st.session_state.activity_log[:200]


def _extract_error_detail(response) -> str:
    try:
        return str(response.json().get("detail", response.text))
    except Exception:
        return response.text or f"HTTP {response.status_code}"


def handle_api_error(response, action: str):
    """
    Given a non-2xx requests.Response, maps the status code to a specific,
    actionable message instead of dumping the raw response body, shows it
    via the right st.* severity, and logs it to the activity log.
    """
    detail = _extract_error_detail(response)
    status = response.status_code

    if status == 400:
        msg = f"Invalid request: {detail}"
        st.warning(f"⚠️ {msg}")
        level = "warning"
    elif status == 413:
        msg = f"File too large: {detail}"
        st.warning(f"⚠️ {msg}")
        level = "warning"
    elif status == 429:
        retry_after = response.headers.get("Retry-After")
        msg = f"Rate limit exceeded: {detail}"
        if retry_after:
            msg += f" Try again in {retry_after}s."
        st.warning(f"⏳ {msg}")
        level = "warning"
    elif status == 502:
        msg = f"The LLM provider failed to respond: {detail}. This is usually transient — try again."
        st.error(f"🤖 {msg}")
        level = "error"
    elif status >= 500:
        msg = f"Server error: {detail}"
        st.error(f"🔥 {msg}")
        level = "error"
    else:
        msg = f"{action} failed ({status}): {detail}"
        st.error(msg)
        level = "error"

    log_event(level, f"{action} failed: {msg}", {"status_code": status, "detail": detail})


def handle_request_exception(e: Exception, action: str):
    """Handles connection-level failures (as opposed to HTTP error responses)."""
    # ConnectTimeout/ReadTimeout are subclasses of both Timeout AND
    # ConnectionError, so the more specific checks must come first.
    if isinstance(e, requests.exceptions.ConnectTimeout):
        msg = f"Could not connect to the API within {CONNECT_TIMEOUT_SECONDS}s. Is it running at {API_URL}?"
    elif isinstance(e, requests.exceptions.ReadTimeout):
        msg = (
            f"{action} took longer than {st.session_state.request_timeout}s and timed out. "
            "Try increasing the timeout in the sidebar's Advanced settings, or simplify your request."
        )
    elif isinstance(e, requests.exceptions.Timeout):
        msg = f"{action} timed out. Try increasing the timeout in the sidebar's Advanced settings."
    elif isinstance(e, requests.exceptions.ConnectionError):
        msg = _api_unreachable_message(API_URL)
    else:
        msg = f"Unexpected error during {action}: {e}"

    st.error(f"❌ {msg}")
    log_event("error", f"{action} error", {"exception_type": type(e).__name__, "message": msg})


def check_backend_health():
    """Hits /health (no auth required) and caches the result in session_state."""
    try:
        resp = requests.get(f"{API_URL}/health", timeout=CONNECT_TIMEOUT_SECONDS)
        if resp.status_code == 200:
            data = resp.json()
            status = data.get("status", "unknown")
            st.session_state.backend_status = "ok" if status == "ok" else "degraded"
            st.session_state.backend_status_detail = data
        else:
            st.session_state.backend_status = "degraded"
            st.session_state.backend_status_detail = {"status_code": resp.status_code}
    except Exception as e:
        st.session_state.backend_status = "down"
        st.session_state.backend_status_detail = {"error": str(e)}
    st.session_state.backend_status_checked_at = datetime.now().strftime("%H:%M:%S")


def fetch_backend_table_names():
    """
    GETs /schema and parses out the currently-registered table names, so
    the sidebar and "already uploaded" checks reflect what the backend
    actually has -- not stale browser session_state. This matters because
    the backend's uploads live in SQLite + Spark on that process, which
    can be wiped by a restart/redeploy (especially on hosts with an
    ephemeral disk); without this, the UI would keep claiming a file is
    "already uploaded" long after the backend has forgotten about it.
    Returns None (not an empty list) on any failure, so a transient
    network hiccup doesn't get mistaken for "no tables uploaded" and wipe
    the sidebar.
    """
    try:
        resp = requests.get(f"{API_URL}/schema", timeout=CONNECT_TIMEOUT_SECONDS)
        if resp.status_code != 200:
            return None
        schema_text = resp.json().get("schema", "") or ""
        return re.findall(r"Table: (\S+) \|", schema_text)
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Session state
# ---------------------------------------------------------------------------
if 'query_history' not in st.session_state:
    st.session_state.query_history = []
if 'uploaded_tables' not in st.session_state:
    st.session_state.uploaded_tables = []
if 'session_id' not in st.session_state:
    st.session_state.session_id = ""
if 'activity_log' not in st.session_state:
    st.session_state.activity_log = []
if 'request_timeout' not in st.session_state:
    st.session_state.request_timeout = DEFAULT_TIMEOUT_SECONDS
if 'backend_status' not in st.session_state:
    check_backend_health()

# This is a shared workspace with no per-user isolation (see README), so
# the table list is refreshed from the backend on every rerun rather than
# just accumulated client-side -- otherwise this session_state would drift
# from reality the moment the backend restarts or someone else uploads.
_live_tables = fetch_backend_table_names()
if _live_tables is not None:
    st.session_state.uploaded_tables = _live_tables

# ---------------------------------------------------------------------------
# Sidebar
# ---------------------------------------------------------------------------
with st.sidebar:
    st.title("Configuration")

    status = st.session_state.backend_status
    pill_class = {"ok": "status-ok", "degraded": "status-degraded", "down": "status-down"}.get(status, "status-unknown")
    pill_label = {"ok": "● Connected", "degraded": "● Degraded", "down": "● Unreachable"}.get(status, "● Unknown")
    col1, col2 = st.columns([3, 1])
    with col1:
        st.markdown(f"<span class='status-pill {pill_class}'>{pill_label}</span>", unsafe_allow_html=True)
    with col2:
        if st.button("↻", help="Re-check backend connection", key="recheck_health"):
            check_backend_health()
            st.rerun()
    st.caption(f"Last checked {st.session_state.get('backend_status_checked_at', 'never')} · {API_URL}")

    st.divider()

    st.subheader("Session Management")
    session_id = st.text_input(
        "Session ID (optional)",
        value=st.session_state.session_id,
        help="Use same session ID to maintain query history"
    )
    st.session_state.session_id = session_id

    if st.button("Clear History", width="stretch"):
        st.session_state.query_history = []
        st.session_state.uploaded_tables = []
        log_event("info", "Cleared local query history and table list")
        st.success("History cleared")

    with st.expander("Advanced"):
        st.session_state.request_timeout = st.slider(
            "Request timeout (seconds)",
            min_value=30, max_value=300, value=st.session_state.request_timeout, step=10,
            help=(
                "How long to wait for a response before giving up. The backend "
                "retries SQL generation internally (up to 3 attempts, each with "
                "its own LLM retries), so complex questions can genuinely take "
                "a while — raise this if you see timeout errors rather than "
                "assuming something is broken."
            ),
        )

    st.divider()

    st.subheader("Data Tables")
    if st.session_state.uploaded_tables:
        for table in st.session_state.uploaded_tables:
            st.code(table, language=None)
    else:
        st.caption("No tables loaded yet")

# ---------------------------------------------------------------------------
# Main content
# ---------------------------------------------------------------------------
st.title("Agentic Data Analyst")
st.markdown(
    "<div class='subtitle'>Query your data with natural language, powered by Gemini or Groq</div>",
    unsafe_allow_html=True
)

tab1, tab2, tab3, tab4, tab5 = st.tabs(["🔍 Query", "📁 Data Upload", "🕐 History", "📋 Logs", "ℹ️ About"])

# TAB 1: QUERY
with tab1:
    st.markdown("### Ask a Question")

    col1, col2 = st.columns([3, 1])
    with col1:
        question = st.text_area(
            "Enter your question",
            placeholder="e.g., How many total albums were sold in Germany?",
            height=100,
            key="question_input"
        )
    with col2:
        st.markdown("#### Suggestions")
        if st.button("Count Records", width="stretch"):
            question = "How many records are in the dataset?"
        if st.button("Show Schema", width="stretch"):
            question = "What columns are in the data?"
        if st.button("Top 10 Records", width="stretch"):
            question = "Show me the top 10 records"

    st.divider()
    col1, col2, col3 = st.columns([1, 1, 1])
    with col2:
        analyze_button = st.button("Analyze", width="stretch", type="primary")

    if analyze_button and question and st.session_state.uploaded_tables:
        with st.spinner("Generating SQL query and executing..."):
            data = {
                "query": question,
                "session_id": st.session_state.session_id
            }
            start_time = time.monotonic()

            try:
                response = requests.post(
                    f"{API_URL}/analyze", data=data,
                    timeout=(CONNECT_TIMEOUT_SECONDS, st.session_state.request_timeout),
                )
                elapsed = time.monotonic() - start_time

                if response.status_code == 200:
                    response_data = response.json()
                    result = response_data.get("result")
                    sql_query = response_data.get("sql_query")
                    reasoning = response_data.get("reasoning")
                    result_type = response_data.get("result_type", "text")
                    returned_session_id = response_data.get("session_id")

                    if returned_session_id:
                        st.session_state.session_id = returned_session_id

                    st.session_state.query_history.append({
                        "timestamp": datetime.now().strftime("%H:%M:%S"),
                        "question": question,
                        "sql": sql_query
                    })
                    log_event("success", f"Query answered in {elapsed:.1f}s", {
                        "question": question, "sql": sql_query, "duration_seconds": round(elapsed, 2),
                    })

                    st.success(f"Analysis complete in {elapsed:.1f}s")

                    st.markdown("#### Generated Query")
                    st.code(sql_query, language="sql")
                    if reasoning:
                        st.caption(f"💡 {reasoning}")

                    st.markdown("#### Results")

                    if result_type == "dataframe" and isinstance(result, list) and len(result) > 0:
                        result_df = pd.DataFrame(result)

                        col1, col2, col3, col4 = st.columns(4)
                        with col1:
                            st.metric("Rows", f"{len(result_df):,}")
                        with col2:
                            st.metric("Columns", len(result_df.columns))
                        with col3:
                            st.metric("Data Points", f"{len(result_df) * len(result_df.columns):,}")
                        with col4:
                            st.metric("Memory", f"{result_df.memory_usage(deep=True).sum() / 1024:.1f} KB")

                        st.divider()
                        st.dataframe(result_df, width="stretch", height=400)
                        st.divider()

                        col1, col2, col3 = st.columns(3)
                        with col1:
                            csv = result_df.to_csv(index=False)
                            st.download_button(
                                label="Download CSV",
                                data=csv,
                                file_name=f"results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
                                mime="text/csv",
                                width="stretch"
                            )
                        with col2:
                            json_data = result_df.to_json(orient='records', indent=2)
                            st.download_button(
                                label="Download JSON",
                                data=json_data,
                                file_name=f"results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json",
                                mime="application/json",
                                width="stretch"
                            )
                        with col3:
                            if len(result_df) > 0 and len(result_df.columns) > 0:
                                numeric_cols = result_df.select_dtypes(include=['number']).columns.tolist()
                                if numeric_cols:
                                    st.bar_chart(result_df.set_index(result_df.columns[0]) if len(result_df.columns) > 1 else result_df)
                    else:
                        st.info(f"Result: {result}")

                else:
                    handle_api_error(response, "Analysis")
            except requests.exceptions.RequestException as e:
                handle_request_exception(e, "Analysis")
    elif analyze_button and not st.session_state.uploaded_tables:
        st.error("Please upload data files first")
    elif analyze_button and not question:
        st.error("Please enter a question")

# TAB 2: DATA UPLOAD
with tab2:
    st.markdown("### Upload Data Files")

    col1, col2 = st.columns([2, 1])
    with col1:
        uploaded_files = st.file_uploader(
            "Choose data files",
            type=["csv", "json", "parquet", "xlsx", "xls"],
            accept_multiple_files=True,
            help="Upload one or more CSV, JSON, Parquet, or Excel files"
        )
    with col2:
        st.write("")
        if uploaded_files:
            st.info(f"{len(uploaded_files)} file(s) ready")

    if uploaded_files:
        st.divider()
        st.markdown("#### Processing Files")

        # Streamlit reruns this whole script top-to-bottom on every
        # interaction, and the sidebar (which lists uploaded_tables) is
        # rendered *before* this tab's code runs — so a table added during
        # this same run wouldn't show up in the sidebar until some other
        # widget triggered a fresh rerun. any_new_upload tracks whether
        # that happened so we can force one rerun ourselves, once, after
        # the whole batch finishes (not per-file, so a multi-file batch
        # isn't interrupted partway through). The `already_processed` guard
        # is what makes that rerun safe: without it, the forced rerun would
        # see the same files still selected in the uploader and re-POST
        # every one of them again. It's checked against the live backend
        # table list (refreshed above), not just local session_state --
        # otherwise this would keep claiming a file is "already uploaded"
        # even after a backend restart wiped it, blocking a real re-upload.
        any_new_upload = False

        for uploaded_file in uploaded_files:
            table_name = _sanitize_table_name(uploaded_file.name)
            file_ext = pathlib.Path(uploaded_file.name).suffix.lower()
            preview_key = f"preview_{uploaded_file.name}"
            already_processed = table_name in st.session_state.uploaded_tables

            col1, col2 = st.columns([3, 1])

            with col1:
                if already_processed:
                    st.success(f"{uploaded_file.name} already uploaded as '{table_name}'")
                else:
                    with st.spinner(f"Processing {uploaded_file.name}..."):
                        # Read the file early for the local preview table,
                        # dispatching by extension (each of these needs the
                        # original bytes, so seek(0) before every read).
                        uploaded_file.seek(0)
                        if file_ext == ".csv":
                            df = pd.read_csv(uploaded_file)
                        elif file_ext == ".json":
                            df = pd.read_json(uploaded_file)
                        elif file_ext == ".parquet":
                            df = pd.read_parquet(uploaded_file)
                        elif file_ext in (".xlsx", ".xls"):
                            df = pd.read_excel(uploaded_file)
                        else:
                            st.error(f"Unsupported file type: {file_ext}")
                            continue

                        with tempfile.NamedTemporaryFile(delete=False, suffix=file_ext) as tmp:
                            uploaded_file.seek(0)
                            tmp.write(uploaded_file.read())
                            upload_path = tmp.name

                        start_time = time.monotonic()
                        with open(upload_path, "rb") as f:
                            files = {"file": (uploaded_file.name, f)}
                            data = {"table_name": table_name}
                            try:
                                response = requests.post(
                                    f"{API_URL}/upload_csv",
                                    files=files,
                                    data=data,
                                    timeout=(CONNECT_TIMEOUT_SECONDS, st.session_state.request_timeout),
                                )
                                elapsed = time.monotonic() - start_time

                                if response.status_code == 200:
                                    if table_name not in st.session_state.uploaded_tables:
                                        st.session_state.uploaded_tables.append(table_name)
                                    st.session_state[preview_key] = df
                                    any_new_upload = True
                                    st.success(f"{uploaded_file.name} uploaded as '{table_name}' in {elapsed:.1f}s")
                                    log_event("success", f"Uploaded {uploaded_file.name} as '{table_name}' in {elapsed:.1f}s", {
                                        "filename": uploaded_file.name, "table_name": table_name,
                                        "rows": len(df), "duration_seconds": round(elapsed, 2),
                                    })
                                else:
                                    handle_api_error(response, f"Upload of {uploaded_file.name}")
                            except requests.exceptions.RequestException as e:
                                handle_request_exception(e, f"Upload of {uploaded_file.name}")

            with col2:
                if st.button("View", key=f"preview_button_{uploaded_file.name}", width="stretch"):
                    pass  # Already stored during upload

            if preview_key in st.session_state:
                df = st.session_state[preview_key]
                st.markdown(f"##### Preview: {uploaded_file.name}")
                st.dataframe(df.head(100), width="stretch")

                col1, col2, col3, col4 = st.columns(4)
                with col1:
                    st.metric("Rows", f"{len(df):,}")
                with col2:
                    st.metric("Columns", len(df.columns))
                with col3:
                    st.metric("Cells", f"{len(df) * len(df.columns):,}")
                with col4:
                    st.metric("Memory", f"{df.memory_usage(deep=True).sum() / 1024:.1f} KB")

                st.divider()

        if any_new_upload:
            st.rerun()

# TAB 3: HISTORY
with tab3:
    st.markdown("### Query History")

    if st.session_state.query_history:
        for i, query_log in enumerate(reversed(st.session_state.query_history)):
            with st.expander(f"{query_log['timestamp']} - {query_log['question'][:50]}..."):
                st.markdown("**Question**")
                st.write(query_log['question'])
                st.markdown("**Generated SQL**")
                st.code(query_log['sql'], language="sql")

                if st.button("Re-run", key=f"rerun_{i}", width="stretch"):
                    st.session_state.question_input = query_log['question']
                    st.rerun()
    else:
        st.info("No query history yet. Run a query to see it here!")

# TAB 4: LOGS
with tab4:
    st.markdown("### Activity Log")
    st.caption(
        "Every request this browser session has made to the API, with timing "
        "and error details. This is client-side only — for the backend's own "
        "structured logs, see its stdout / core/observability.py."
    )

    col1, col2, col3 = st.columns([1, 1, 4])
    with col1:
        if st.button("Clear Logs", width="stretch"):
            st.session_state.activity_log = []
            st.rerun()
    with col2:
        if st.session_state.activity_log:
            log_text = "\n".join(
                f"[{e['timestamp']}] {e['level'].upper()}: {e['message']}"
                for e in st.session_state.activity_log
            )
            st.download_button(
                "Download", data=log_text,
                file_name=f"activity_log_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt",
                width="stretch",
            )

    st.divider()

    if st.session_state.activity_log:
        icon_map = {"info": "ℹ️", "success": "✅", "warning": "⚠️", "error": "❌"}
        level_counts = {}
        for entry in st.session_state.activity_log:
            level_counts[entry["level"]] = level_counts.get(entry["level"], 0) + 1
        summary = " · ".join(f"{icon_map.get(lvl, '•')} {count}" for lvl, count in level_counts.items())
        st.caption(summary)

        for entry in st.session_state.activity_log:
            icon = icon_map.get(entry["level"], "•")
            with st.expander(f"{icon} {entry['timestamp']} — {entry['message']}", expanded=False):
                if entry["details"]:
                    st.json(entry["details"])
                else:
                    st.caption("No additional details")
    else:
        st.info("No activity yet. Upload a file or run a query to see logs here.")

# TAB 5: ABOUT
with tab5:
    st.markdown("### About")

    col1, col2 = st.columns(2)

    with col1:
        st.markdown("**Features**")
        st.markdown("""
        - Natural language to SQL, with the model's own reasoning shown
        - Configurable LLM provider (Gemini or Groq)
        - Multi-format uploads: CSV, JSON, Parquet, Excel
        - Rate limiting and exact-text query caching
        - Query history + full client-side activity log
        - Export results as CSV or JSON
        """)

    with col2:
        st.markdown("**Technology Stack**")
        st.markdown("""
        - Backend: FastAPI (async) + PySpark
        - Frontend: Streamlit
        - LLM: Google Gemini or Groq (configurable)
        - Database: Spark SQL, cached in-memory for smaller files
        - Deployment: Docker + Compose
        - Storage: SQLite-backed uploads, session history, query cache
        """)

    st.divider()

    col1, col2, col3 = st.columns(3)
    with col1:
        st.info(f"API docs: {API_URL}/docs")
    with col2:
        if st.session_state.backend_status == "ok":
            st.success("Backend reachable and healthy")
        elif st.session_state.backend_status == "degraded":
            st.warning("Backend reachable but degraded")
        else:
            st.error("Backend unreachable")
    with col3:
        st.caption(f"Connected to: {API_URL}")

# Footer
st.divider()
st.markdown(
    "<div class='footer'>Agentic Data Analyst</div>",
    unsafe_allow_html=True
)
