import os
import pathlib
import streamlit as st
import tempfile
import pandas as pd
from pyspark.sql import SparkSession
import requests
import json
from datetime import datetime

# Page configuration
st.set_page_config(
    page_title="Agentic Data Analyst",
    page_icon="▸",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for modern styling
st.markdown("""
    <style>
    /* Modern color palette - slate, indigo, zinc */
    :root {
        --primary: #4338ca;
        --primary-light: #5b5fe8;
        --primary-dark: #312e81;
        --surface: #ffffff;
        --surface-secondary: #f8fafc;
        --border: #e2e8f0;
        --text-primary: #0f172a;
        --text-secondary: #475569;
        --text-tertiary: #64748b;
        --success: #10b981;
        --warning: #f59e0b;
        --error: #ef4444;
    }
    
    /* Root styling */
    * {
        margin: 0;
        padding: 0;
    }
    
    .main {
        padding-top: 2rem;
        background-color: #ffffff;
    }
    
    /* Typography */
    h1, h2, h3 {
        color: var(--text-primary);
        font-weight: 600;
        letter-spacing: -0.01em;
    }
    
    h1 {
        font-size: 2rem;
        margin-bottom: 0.5rem;
    }
    
    h2 {
        font-size: 1.5rem;
        margin-top: 1.5rem;
        margin-bottom: 1rem;
    }
    
    h3 {
        font-size: 1.125rem;
        margin-bottom: 0.75rem;
    }
    
    p, span {
        color: var(--text-secondary);
        line-height: 1.6;
    }
    
    /* Tabs styling */
    .stTabs [data-baseweb="tab-list"] {
        gap: 1rem;
        border-bottom: 2px solid var(--border);
        padding-bottom: 0;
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
    
    .stTabs [data-baseweb="tab-list"] button:hover {
        color: var(--text-primary);
    }
    
    /* Button styling */
    .stButton > button {
        background-color: var(--primary) !important;
        color: #ffffff !important;
        border: none !important;
        border-radius: 0.5rem !important;
        font-weight: 500 !important;
        font-size: 0.95rem !important;
        padding: 0.625rem 1rem !important;
        transition: all 0.2s ease !important;
        text-transform: none !important;
    }
    
    .stButton > button:hover {
        background-color: var(--primary-dark) !important;
        box-shadow: 0 4px 6px rgba(79, 70, 229, 0.1) !important;
    }
    
    .stButton > button * {
        color: #ffffff !important;
        font-weight: 500 !important;
    }
    
    /* Input styling */
    .stTextInput > div > div > input,
    .stTextArea > div > div > textarea,
    .stSelectbox > div > div > select {
        border: 1px solid var(--border);
        border-radius: 0.5rem;
        font-size: 0.95rem;
        padding: 0.75rem;
        background-color: var(--surface-secondary);
        color: var(--text-primary);
    }
    
    .stTextInput > div > div > input:focus,
    .stTextArea > div > div > textarea:focus,
    .stSelectbox > div > div > select:focus {
        border-color: var(--primary);
        box-shadow: 0 0 0 3px rgba(79, 70, 229, 0.1);
    }
    
    /* Container styling */
    .container {
        background-color: var(--surface-secondary);
        border: 1px solid var(--border);
        border-radius: 0.75rem;
        padding: 1.5rem;
        margin: 1rem 0;
    }
    
    .container-compact {
        background-color: var(--surface-secondary);
        border: 1px solid var(--border);
        border-radius: 0.5rem;
        padding: 1rem;
        margin: 0.5rem 0;
    }
    
    /* Status badges */
    .badge {
        display: inline-block;
        padding: 0.375rem 0.75rem;
        border-radius: 0.25rem;
        font-size: 0.8125rem;
        font-weight: 500;
        text-transform: uppercase;
        letter-spacing: 0.05em;
    }
    
    .badge-success {
        background-color: #d1fae5;
        color: #065f46;
    }
    
    .badge-warning {
        background-color: #fef3c7;
        color: #92400e;
    }
    
    .badge-error {
        background-color: #fee2e2;
        color: #7f1d1d;
    }
    
    .badge-info {
        background-color: #dbeafe;
        color: #0c2d6b;
    }
    
    /* Metric cards */
    .metric-container {
        display: flex;
        gap: 1rem;
        margin: 1rem 0;
    }
    
    .metric-card {
        background: var(--surface-secondary);
        border: 1px solid var(--border);
        border-radius: 0.75rem;
        padding: 1.25rem;
        flex: 1;
        text-align: center;
    }
    
    .metric-value {
        font-size: 1.875rem;
        font-weight: 600;
        color: var(--primary);
        margin: 0.5rem 0;
    }
    
    .metric-label {
        font-size: 0.875rem;
        color: var(--text-tertiary);
        text-transform: uppercase;
        letter-spacing: 0.05em;
        font-weight: 500;
    }
    
    /* SQL code block */
    .sql-code {
        background-color: #1e293b;
        color: #e2e8f0;
        padding: 1rem;
        border-radius: 0.5rem;
        font-family: 'Menlo', 'Courier New', monospace;
        font-size: 0.875rem;
        line-height: 1.5;
        overflow-x: auto;
        margin: 1rem 0;
        border: 1px solid #334155;
    }
    
    /* Data grid */
    .dataframe {
        font-size: 0.9rem;
    }
    
    /* Sidebar styling */
    .css-1d391kg {
        background-color: #f8fafc;
        border-right: 1px solid var(--border);
    }
    
    .sidebar-section {
        margin: 1.5rem 0;
    }
    
    /* Expander styling */
    .streamlit-expanderHeader {
        background-color: var(--surface-secondary);
        border: 1px solid var(--border);
        border-radius: 0.5rem;
        padding: 1rem;
        font-weight: 500;
    }
    
    /* Divider */
    .divider {
        height: 1px;
        background-color: var(--border);
        margin: 1.5rem 0;
    }
    
    /* Alert boxes */
    .success-message {
        background-color: #ecfdf5;
        border-left: 4px solid var(--success);
        padding: 1rem;
        border-radius: 0.5rem;
        color: #065f46;
        margin: 1rem 0;
    }
    
    .error-message {
        background-color: #fef2f2;
        border-left: 4px solid var(--error);
        padding: 1rem;
        border-radius: 0.5rem;
        color: #7f1d1d;
        margin: 1rem 0;
    }
    
    .info-message {
        background-color: #eff6ff;
        border-left: 4px solid #3b82f6;
        padding: 1rem;
        border-radius: 0.5rem;
        color: #0c2d6b;
        margin: 1rem 0;
    }
    
    /* Footer */
    .footer {
        text-align: center;
        color: var(--text-tertiary);
        font-size: 0.8125rem;
        margin-top: 3rem;
        padding-top: 1.5rem;
        border-top: 1px solid var(--border);
    }
    
    /* Subtitle styling */
    .subtitle {
        color: var(--text-secondary);
        font-size: 1rem;
        margin-bottom: 1.5rem;
        line-height: 1.6;
    }
    </style>
""", unsafe_allow_html=True)

# Use localhost for local development, or set API_URL env var for deployment
API_URL = os.getenv("API_URL", "http://localhost:8000")

def _api_unreachable_message(api_url: str) -> str:
    return (
        f"Cannot reach API at {api_url}. "
        "Set API_URL to your backend URL in Streamlit secrets or environment."
    )

# Initialize session state
if 'query_history' not in st.session_state:
    st.session_state.query_history = []
if 'uploaded_tables' not in st.session_state:
    st.session_state.uploaded_tables = []
if 'session_id' not in st.session_state:
    st.session_state.session_id = ""
if 'auth_token' not in st.session_state:
    st.session_state.auth_token = "secret-token"

# Sidebar
with st.sidebar:
    st.title("Configuration")
    
    st.divider()
    
    st.subheader("Authentication")
    auth_token = st.text_input(
        "API Auth Token",
        value=st.session_state.auth_token,
        type="password",
        key="auth_token_input",
        help="Secure token for API authentication"
    )
    st.session_state.auth_token = auth_token
    
    st.divider()
    
    st.subheader("Session Management")
    session_id = st.text_input(
        "Session ID (optional)",
        value=st.session_state.session_id,
        help="Use same session ID to maintain query history"
    )
    st.session_state.session_id = session_id
    
    if st.button("Clear History", use_container_width=True):
        st.session_state.query_history = []
        st.session_state.uploaded_tables = []
        st.success("History cleared")
    
    st.divider()
    
    st.subheader("Data Tables")
    if st.session_state.uploaded_tables:
        for table in st.session_state.uploaded_tables:
            st.code(table, language=None)
    else:
        st.caption("No tables loaded yet")

# Main content
st.title("Agentic Data Analyst")
st.markdown(
    "<div class='subtitle'>Query your data with natural language, powered by Gemini 2.5 Pro</div>",
    unsafe_allow_html=True
)

# Create tabs
tab1, tab2, tab3, tab4 = st.tabs(["Query", "Data Upload", "History", "About"])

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
        if st.button("Count Records", use_container_width=True):
            question = "How many records are in the dataset?"
        if st.button("Show Schema", use_container_width=True):
            question = "What columns are in the data?"
        if st.button("Top 10 Records", use_container_width=True):
            question = "Show me the top 10 records"
    
    # Analyze button
    st.divider()
    col1, col2, col3 = st.columns([1, 1, 1])
    with col2:
        analyze_button = st.button("Analyze", use_container_width=True, type="primary")
    
    if analyze_button and question and st.session_state.uploaded_tables:
        with st.spinner("Generating SQL query and executing..."):
            headers = {"Authorization": f"Bearer {auth_token}"}
            data = {
                "query": question,
                "session_id": st.session_state.session_id
            }
            
            try:
                response = requests.post(f"{API_URL}/analyze", data=data, headers=headers, timeout=60)
                
                if response.status_code == 200:
                    response_data = response.json()
                    result = response_data.get("result")
                    sql_query = response_data.get("sql_query")
                    result_type = response_data.get("result_type", "text")
                    returned_session_id = response_data.get("session_id")
                    
                    # Update session_id from API response
                    if returned_session_id:
                        st.session_state.session_id = returned_session_id
                    
                    # Add to history
                    st.session_state.query_history.append({
                        "timestamp": datetime.now().strftime("%H:%M:%S"),
                        "question": question,
                        "sql": sql_query
                    })
                    
                    # Success message
                    st.success("Analysis complete")
                    
                    # Display SQL Query
                    st.markdown("#### Generated Query")
                    st.code(sql_query, language="sql")
                    
                    # Display Results
                    st.markdown("#### Results")
                    
                    if result_type == "dataframe" and isinstance(result, list) and len(result) > 0:
                        result_df = pd.DataFrame(result)
                        
                        # Display statistics in a clean row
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
                        
                        # Display dataframe
                        st.dataframe(result_df, use_container_width=True, height=400)
                        
                        st.divider()
                        
                        # Export options
                        col1, col2, col3 = st.columns(3)
                        with col1:
                            csv = result_df.to_csv(index=False)
                            st.download_button(
                                label="Download CSV",
                                data=csv,
                                file_name=f"results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
                                mime="text/csv",
                                use_container_width=True
                            )
                        with col2:
                            json_data = result_df.to_json(orient='records', indent=2)
                            st.download_button(
                                label="Download JSON",
                                data=json_data,
                                file_name=f"results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json",
                                mime="application/json",
                                use_container_width=True
                            )
                        with col3:
                            if len(result_df) > 0 and len(result_df.columns) > 0:
                                numeric_cols = result_df.select_dtypes(include=['number']).columns.tolist()
                                if numeric_cols:
                                    st.bar_chart(result_df.set_index(result_df.columns[0]) if len(result_df.columns) > 1 else result_df)
                    else:
                        st.info(f"Result: {result}")
                        
                else:
                    st.error(f"Analysis failed: {response.text}")
            except requests.exceptions.ConnectionError:
                st.error(_api_unreachable_message(API_URL))
            except requests.exceptions.Timeout:
                st.error("Request timed out. Please try a simpler query.")
            except Exception as e:
                st.error(f"Error: {str(e)}")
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
            "Choose CSV files",
            type=["csv"],
            accept_multiple_files=True,
            help="Upload one or more CSV files"
        )
    with col2:
        st.write("")  # Spacing
        if uploaded_files:
            st.info(f"{len(uploaded_files)} file(s) ready")
    
    if uploaded_files:
        st.divider()
        st.markdown("#### Processing Files")
        
        for uploaded_file in uploaded_files:
            col1, col2 = st.columns([3, 1])
            
            with col1:
                with st.spinner(f"Processing {uploaded_file.name}..."):
                    base_name = pathlib.Path(uploaded_file.name).stem
                    table_name = base_name.replace(" ", "_").replace("-", "_")
                    
                    # Read CSV early for preview and upload
                    uploaded_file.seek(0)
                    df = pd.read_csv(uploaded_file)
                    
                    with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp:
                        uploaded_file.seek(0)
                        tmp.write(uploaded_file.read())
                        csv_path = tmp.name
                    
                    # Upload to API
                    with open(csv_path, "rb") as f:
                        files = {"file": (uploaded_file.name, f, "text/csv")}
                        data = {"table_name": table_name}
                        headers = {"Authorization": f"Bearer {auth_token}"}
                        try:
                            response = requests.post(
                                f"{API_URL}/upload_csv",
                                files=files,
                                data=data,
                                headers=headers,
                                timeout=60
                            )

                            if response.status_code == 200:
                                if table_name not in st.session_state.uploaded_tables:
                                    st.session_state.uploaded_tables.append(table_name)
                                st.session_state[f"preview_{uploaded_file.name}"] = df
                                st.success(f"{uploaded_file.name} uploaded as '{table_name}'")
                            else:
                                error_detail = response.text if response.text else f"HTTP {response.status_code}"
                                st.error(f"Failed to upload {uploaded_file.name}: {error_detail}")
                        except requests.exceptions.ConnectionError:
                            st.error(_api_unreachable_message(API_URL))
                        except requests.exceptions.Timeout:
                            st.error("Upload timed out. Please try a smaller file.")
                        except Exception as e:
                            st.error(f"Upload error: {str(e)}")
            
            with col2:
                # Show preview button
                if st.button("View", key=f"preview_button_{uploaded_file.name}", use_container_width=True):
                    pass  # Already stored during upload
            
            # Show preview if stored
            if f"preview_{uploaded_file.name}" in st.session_state:
                df = st.session_state[f"preview_{uploaded_file.name}"]
                st.markdown(f"##### Preview: {uploaded_file.name}")
                st.dataframe(df.head(100), use_container_width=True)
                
                # Show statistics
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
                
                if st.button("Re-run", key=f"rerun_{i}", use_container_width=True):
                    st.session_state.question_input = query_log['question']
                    st.rerun()
    else:
        st.info("No query history yet. Run a query to see it here!")

# TAB 4: ABOUT
with tab4:
    st.markdown("### About")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("**Features**")
        st.markdown("""
        - Natural language SQL generation
        - AI-powered analysis (Gemini 2.5 Pro)
        - Secure authentication
        - Query history tracking
        - Real-time data processing
        - Export results (CSV, JSON)
        - Session management
        """)
    
    with col2:
        st.markdown("**Technology Stack**")
        st.markdown("""
        - Backend: FastAPI + PySpark
        - Frontend: Streamlit
        - LLM: Google Gemini 2.5 Pro
        - Database: In-memory Spark SQL
        - Deployment: Docker + Compose
        - Storage: Temporary CSV storage
        """)
    
    st.divider()
    
    col1, col2, col3 = st.columns(3)
    with col1:
        st.info("API docs available at /docs")
    with col2:
        st.success("All systems operational")
    with col3:
        st.caption("Beta version 2.0")

# Footer
st.divider()
st.markdown(
    "<div class='footer'>Agentic Data Analyst | Built with modern web technologies | Powered by Google Gemini</div>",
    unsafe_allow_html=True
)

