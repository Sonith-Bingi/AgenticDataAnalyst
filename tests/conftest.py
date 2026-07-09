"""
Shared pytest fixtures.

`pyspark` is stubbed out module-wide (see _install_pyspark_stub() below,
run at import time — before any test module imports api.server / core.*)
rather than run for real. A real JVM adds real time/complexity to a suite
meant for fast feedback on every push, and the real-Spark behavior this
stub deliberately doesn't re-verify (schema inference, caching thresholds,
TRY_CAST semantics, LIMIT enforcement, GROUP BY correctness) was manually
verified against a real Spark session multiple times during development —
see the project's session history / README for that record. This suite
tests the application logic around Spark (auth, tenant isolation, SQL
validation and rewriting, rate limiting, caching, multi-format detection,
async behavior, error handling), not Spark's own query engine.
"""
import json
import sys
import types

import pytest


def _install_pyspark_stub():
    if "pyspark" in sys.modules:
        return  # already installed by an earlier import in this process

    pyspark = types.ModuleType("pyspark")
    pyspark_sql = types.ModuleType("pyspark.sql")

    class FakeDF:
        def __init__(self, pandas_df, session):
            self._pandas_df = pandas_df
            self._session = session
            self.schema = types.SimpleNamespace(
                fields=[
                    types.SimpleNamespace(name=c, dataType=str(pandas_df[c].dtype))
                    for c in pandas_df.columns
                ]
            )

        def createOrReplaceTempView(self, name):
            self._session.tables[name] = self

        def count(self):
            return len(self._pandas_df)

        def toPandas(self):
            return self._pandas_df

    class FakeReader:
        def __init__(self, session):
            self._session = session
            self._opts = {}

        def option(self, k, v):
            self._opts[k] = v
            return self

        def csv(self, path):
            import pandas as pd
            return FakeDF(pd.read_csv(path), self._session)

        def json(self, path):
            import pandas as pd
            return FakeDF(pd.read_json(path), self._session)

        def parquet(self, path):
            import pandas as pd
            return FakeDF(pd.read_parquet(path), self._session)

    class FakeCatalogEntry:
        def __init__(self, name):
            self.name = name

    class FakeCatalog:
        def __init__(self, session):
            self._session = session

        def listTables(self):
            return [FakeCatalogEntry(n) for n in self._session.tables]

        def cacheTable(self, name):
            self._session.cached.add(name)

        def uncacheTable(self, name):
            self._session.cached.discard(name)

    class FakeSparkSession:
        """
        Each instance owns its own tables/cached state (mirroring a real
        SparkSession's temp-view catalog) instead of sharing class-level
        state — the test suite gets a fresh instance per test via the
        _isolated_env fixture busting sys.modules, so isolation falls out
        of that rather than needing manual resets here.
        """

        def __init__(self):
            self.tables = {}
            self.cached = set()
            self.catalog = FakeCatalog(self)
            # Overridable per-test: what spark.sql(query) returns. Defaults
            # to whichever registered table the query text mentions.
            self.next_sql_result = None

        def sql(self, query):
            import pandas as pd
            if self.next_sql_result is not None:
                return FakeDF(self.next_sql_result, self)
            for name, df in self.tables.items():
                if name in query:
                    return df
            return FakeDF(pd.DataFrame(), self)

        def table(self, name):
            return self.tables[name]

        def createDataFrame(self, pandas_df):
            # Used by core/spark_engine.py's Excel path -- Spark has no
            # native Excel reader, so pandas reads the sheet and hands it
            # to Spark via createDataFrame().
            return FakeDF(pandas_df, self)

        @property
        def read(self):
            return FakeReader(self)

    class FakeBuilder:
        def appName(self, *a, **k):
            return self

        def master(self, *a, **k):
            return self

        def config(self, *a, **k):
            return self

        def getOrCreate(self):
            return FakeSparkSession()

    pyspark_sql.SparkSession = types.SimpleNamespace(builder=FakeBuilder())
    pyspark.sql = pyspark_sql
    sys.modules["pyspark"] = pyspark
    sys.modules["pyspark.sql"] = pyspark_sql

    # Excel reads go through pandas directly in core/spark_engine.py
    # (Spark has no native Excel reader), so no stub needed for that path.


_install_pyspark_stub()


@pytest.fixture(autouse=True)
def _isolated_env(monkeypatch, tmp_path):
    """Every test gets a fresh SQLite db, a fresh (stubbed) Spark session, and known env vars."""
    monkeypatch.setenv("API_TOKENS", "test-token,test-token-2")
    monkeypatch.setenv("GEMINI_API_KEY", "fake-key")
    monkeypatch.setenv("STORAGE_DB_PATH", str(tmp_path / "test.db"))
    monkeypatch.setenv("RATE_LIMIT_REQUESTS", "1000")
    monkeypatch.setenv("RATE_LIMIT_WINDOW_SECONDS", "60")

    # Force a fresh import of every app module so this test gets its own
    # Settings() (picking up the env vars just set above) and its own
    # Spark session / agent / storage instances. Without this, modules
    # imported by an earlier test stay cached and leak state (uploaded
    # tables, session history, rate-limit counters) into this one.
    for mod in list(sys.modules):
        if mod == "config" or mod.startswith(("api.", "agent.", "core.")):
            del sys.modules[mod]

    yield


@pytest.fixture
def app_module():
    """Fresh import of api.server for a test, honoring the env vars set by _isolated_env."""
    import api.server as server
    return server


@pytest.fixture
def client(app_module):
    from fastapi.testclient import TestClient
    return TestClient(app_module.app)


@pytest.fixture
def auth_headers():
    return {"Authorization": "Bearer test-token"}


@pytest.fixture
def fake_llm_response(monkeypatch):
    """
    Patches httpx.AsyncClient.post so any Gemini/Groq call in the test
    returns a canned structured SQL response instead of hitting a real API.
    Returns a small controller object so tests can change the SQL/reasoning
    mid-test or count calls.
    """
    import httpx

    state = {"sql": "SELECT * FROM customers", "reasoning": "default reasoning", "calls": 0}

    class FakeResponse:
        status_code = 200

        def json(self):
            payload = json.dumps({"sql": state["sql"], "reasoning": state["reasoning"]})
            return {
                "candidates": [{"content": {"parts": [{"text": payload}]}}],
                "choices": [{"message": {"content": payload}}],
                "usageMetadata": {"promptTokenCount": 1, "candidatesTokenCount": 1, "totalTokenCount": 2},
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            }

        text = "{}"

    async def fake_post(self, url, json=None, headers=None):
        state["calls"] += 1
        return FakeResponse()

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    return state
