from fastapi import FastAPI, UploadFile, File, Form, Depends
from config import Settings
from agent.planner import DataAnalystAgent
from api.auth import get_current_user
import tempfile
import os
import uuid

app = FastAPI()
settings = Settings()
agent = DataAnalystAgent(settings)

# Persistent storage directory
PERSIST_DIR = "persistent_uploads"
os.makedirs(PERSIST_DIR, exist_ok=True)

# Simple session store (in-memory, for demo)
session_store = {}

# Track uploaded files for re-registration
uploaded_files = {}  # {table_name: file_path}

@app.post("/analyze")
def analyze(query: str = Form(...), session_id: str = Form(None), user=Depends(get_current_user)):
    if not session_id:
        session_id = str(uuid.uuid4())
    
    # Re-register all uploaded tables before query execution
    for table_name, file_path in uploaded_files.items():
        if os.path.exists(file_path):
            agent.spark_engine.register_csv(file_path, table_name)
    
    history = session_store.get(session_id, [])
    
    # Pass conversation history to agent for context
    result = agent.run_agentic_loop(query, conversation_history=history)
    sql_query = agent.last_sql
    
    # Save history for session continuity
    history.append({
        "question": query,
        "sql": sql_query,
        "result": str(result),
        "timestamp": __import__('datetime').datetime.now().isoformat()
    })
    session_store[session_id] = history
    
    # Convert pandas dataframe to dict for JSON serialization
    result_dict = result.to_dict(orient='records') if hasattr(result, 'to_dict') else str(result)
    
    return {
        "result": result_dict,
        "sql_query": sql_query,
        "session_id": session_id,
        "result_type": "dataframe" if hasattr(result, 'to_dict') else "text"
    }

@app.post("/upload_csv")
def upload_csv(file: UploadFile = File(...), table_name: str = Form(...), user=Depends(get_current_user)):
    file_id = str(uuid.uuid4())
    file_path = os.path.join(PERSIST_DIR, f"{file_id}_{table_name}.csv")
    with open(file_path, "wb") as f:
        f.write(file.file.read())
    
    # Register immediately and track for future requests
    agent.spark_engine.register_csv(file_path, table_name)
    uploaded_files[table_name] = file_path
    
    return {"status": f"File uploaded and registered as table '{table_name}'", "file_path": file_path}

@app.get("/schema")
def get_schema(user=Depends(get_current_user)):
    return {"schema": agent.spark_engine.get_schema()}

@app.get("/session/{session_id}")
def get_session_history(session_id: str, user=Depends(get_current_user)):
    history = session_store.get(session_id, [])
    return {"history": history}
