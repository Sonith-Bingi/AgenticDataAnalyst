import os

import pandas as pd
import pytest


def _upload(client, content: bytes, filename: str, table_name: str):
    return client.post(
        "/upload_csv",
        files={"file": (filename, content, "application/octet-stream")},
        data={"table_name": table_name},
    )


CUSTOMERS_CSV = b"id,name,country\n1,alice,USA\n2,bob,Canada\n"


def test_health(client):
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["spark"] is True


def test_upload_then_schema_reflects_it(client):
    resp = _upload(client, CUSTOMERS_CSV, "customers.csv", "customers")
    assert resp.status_code == 200, resp.text

    schema = client.get("/schema").json()["schema"]
    assert "customers" in schema
    assert "name" in schema


def test_invalid_table_name_rejected(client):
    resp = _upload(client, CUSTOMERS_CSV, "c.csv", "bad name!")
    assert resp.status_code == 400


def test_unsupported_file_extension_rejected(client):
    resp = _upload(client, b"hello", "notes.txt", "notes")
    assert resp.status_code == 400


def test_oversized_upload_rejected_and_cleaned_up(client, app_module, monkeypatch):
    monkeypatch.setattr(app_module, "_MAX_UPLOAD_BYTES", 10)
    before = set(os.listdir(app_module.PERSIST_DIR)) if os.path.exists(app_module.PERSIST_DIR) else set()
    resp = _upload(client, CUSTOMERS_CSV, "big.csv", "big")
    assert resp.status_code == 413
    after = set(os.listdir(app_module.PERSIST_DIR)) if os.path.exists(app_module.PERSIST_DIR) else set()
    assert after == before, "a rejected oversized upload must not leave a partial file on disk"


def test_reupload_same_table_cleans_up_old_file(client):
    r1 = _upload(client, CUSTOMERS_CSV, "customers.csv", "customers")
    first_path = r1.json()["file_path"]
    assert os.path.exists(first_path)

    r2 = _upload(client, b"id,name,country\n1,zoe,France\n", "customers_v2.csv", "customers")
    second_path = r2.json()["file_path"]

    assert second_path != first_path
    assert not os.path.exists(first_path), "re-uploading a table must remove the previous physical file"
    assert os.path.exists(second_path)


def test_session_history_is_scoped_by_session_id(client, fake_llm_response):
    _upload(client, CUSTOMERS_CSV, "c.csv", "customers")

    client.post("/analyze", data={"query": "how many?", "session_id": "session-a"})

    hist_a = client.get("/session/session-a").json()["history"]
    hist_b = client.get("/session/session-b").json()["history"]
    assert len(hist_a) == 1
    assert len(hist_b) == 0


class TestAnalyze:
    def test_analyze_without_upload_returns_a_helpful_message_not_an_error(self, client, fake_llm_response):
        resp = client.post("/analyze", data={"query": "anything", "session_id": "s1"})
        assert resp.status_code == 200
        assert "upload" in resp.json()["result"].lower()

    def test_analyze_returns_sql_and_reasoning(self, client, fake_llm_response):
        _upload(client, CUSTOMERS_CSV, "c.csv", "customers")
        fake_llm_response["sql"] = "SELECT * FROM customers"
        fake_llm_response["reasoning"] = "showing all customers as requested"

        resp = client.post("/analyze", data={"query": "show everyone", "session_id": "s1"})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["reasoning"] == "showing all customers as requested"
        assert "customers" in body["sql_query"]

    def test_llm_failure_returns_clean_502_not_a_bare_500(self, client, app_module, monkeypatch):
        _upload(client, CUSTOMERS_CSV, "c.csv", "customers")

        import httpx

        class FailingResponse:
            status_code = 500
            text = "upstream is down"

            def json(self):
                raise ValueError("not json")

        async def failing_post(self, url, json=None, headers=None):
            return FailingResponse()

        monkeypatch.setattr(httpx.AsyncClient, "post", failing_post)

        resp = client.post("/analyze", data={"query": "anything", "session_id": "s1"})
        assert resp.status_code == 502
        assert "LLM request failed" in resp.json()["detail"]

    def test_llm_network_error_returns_clean_502_not_a_bare_500(self, client, app_module, monkeypatch):
        """
        A raw network-level httpx error (timeout, DNS failure, or --
        concretely -- an api key with a stray trailing newline producing
        httpx.LocalProtocolError building the Authorization header) used to
        propagate straight past generate_sql()'s retry loop uncaught,
        crashing the request as a bare 500 instead of the same clean 502
        a bad LLM response gets.
        """
        _upload(client, CUSTOMERS_CSV, "c.csv", "customers")

        import httpx

        async def raising_post(self, url, json=None, headers=None):
            raise httpx.ConnectTimeout("connection timed out")

        monkeypatch.setattr(httpx.AsyncClient, "post", raising_post)

        resp = client.post("/analyze", data={"query": "anything", "session_id": "s1"})
        assert resp.status_code == 502
        assert "LLM request failed" in resp.json()["detail"]


class TestQueryCache:
    def test_repeated_question_hits_cache_not_the_llm(self, client, fake_llm_response):
        _upload(client, CUSTOMERS_CSV, "c.csv", "customers")

        client.post("/analyze", data={"query": "how many customers?", "session_id": "s1"})
        assert fake_llm_response["calls"] == 1

        client.post("/analyze", data={"query": "how many customers?", "session_id": "s2"})
        assert fake_llm_response["calls"] == 1, "second call with a fresh session should hit the cache"

    def test_case_and_whitespace_variations_still_hit_cache(self, client, fake_llm_response):
        _upload(client, CUSTOMERS_CSV, "c.csv", "customers")

        client.post("/analyze", data={"query": "How many customers?", "session_id": "s1"})
        client.post("/analyze", data={"query": "  how many   customers?  ", "session_id": "s2"})
        assert fake_llm_response["calls"] == 1

    def test_followup_with_conversation_history_bypasses_cache(self, client, fake_llm_response):
        _upload(client, CUSTOMERS_CSV, "c.csv", "customers")

        client.post("/analyze", data={"query": "how many customers?", "session_id": "s1"})
        assert fake_llm_response["calls"] == 1
        # Same session_id -> now has conversation history -> must NOT be a cache hit
        client.post("/analyze", data={"query": "how many customers?", "session_id": "s1"})
        assert fake_llm_response["calls"] == 2

    def test_reupload_invalidates_cache(self, client, fake_llm_response):
        _upload(client, CUSTOMERS_CSV, "c.csv", "customers")
        client.post("/analyze", data={"query": "how many customers?", "session_id": "s1"})
        assert fake_llm_response["calls"] == 1

        _upload(client, b"id,name,country\n1,a,X\n2,b,Y\n3,c,Z\n", "c2.csv", "customers")
        client.post("/analyze", data={"query": "how many customers?", "session_id": "s2"})
        assert fake_llm_response["calls"] == 2, "re-upload should invalidate the cache"


class TestRateLimiting:
    def test_cheap_endpoints_are_not_rate_limited(self, client, app_module, monkeypatch):
        monkeypatch.setattr(app_module.rate_limiter, "max_requests", 1)
        for _ in range(5):
            resp = client.get("/schema")
            assert resp.status_code == 200

    def test_analyze_is_rate_limited(self, client, fake_llm_response, app_module, monkeypatch):
        _upload(client, CUSTOMERS_CSV, "c.csv", "customers")
        monkeypatch.setattr(app_module.rate_limiter, "max_requests", 2)

        statuses = [
            client.post("/analyze", data={"query": f"q{i}", "session_id": f"s{i}"}).status_code
            for i in range(5)
        ]
        assert 429 in statuses

    def test_rate_limit_response_has_retry_after_header(self, client, app_module, monkeypatch):
        monkeypatch.setattr(app_module.rate_limiter, "max_requests", 0)
        resp = client.post("/analyze", data={"query": "x", "session_id": "s1"})
        assert resp.status_code == 429
        assert "Retry-After" in resp.headers


class TestMultiFormatUploads:
    def test_json_upload(self, client, tmp_path):
        df = pd.DataFrame({"id": [1, 2], "category": ["a", "b"]})
        path = tmp_path / "items.json"
        df.to_json(path, orient="records")
        with open(path, "rb") as f:
            resp = client.post(
                "/upload_csv",
                files={"file": ("items.json", f, "application/json")},
                data={"table_name": "items"},
            )
        assert resp.status_code == 200, resp.text

    def test_parquet_upload(self, client, tmp_path):
        df = pd.DataFrame({"id": [1, 2], "value": [1.5, 2.5]})
        path = tmp_path / "items.parquet"
        df.to_parquet(path)
        with open(path, "rb") as f:
            resp = client.post(
                "/upload_csv",
                files={"file": ("items.parquet", f, "application/octet-stream")},
                data={"table_name": "items"},
            )
        assert resp.status_code == 200, resp.text

    def test_excel_upload(self, client, tmp_path):
        pytest.importorskip("openpyxl")
        df = pd.DataFrame({"id": [1, 2], "value": [1.5, 2.5]})
        path = tmp_path / "items.xlsx"
        df.to_excel(path, index=False)
        with open(path, "rb") as f:
            resp = client.post(
                "/upload_csv",
                files={"file": ("items.xlsx", f, "application/vnd.openxmlformats")},
                data={"table_name": "items"},
            )
        assert resp.status_code == 200, resp.text


def test_rehydration_restores_uploads_after_a_restart(client, app_module):
    """Uploads recorded in storage should be re-registered into a fresh
    Spark session automatically -- simulates what _rehydrate_from_storage
    does at process startup after a restart."""
    _upload(client, CUSTOMERS_CSV, "c.csv", "customers")

    # Simulate a restart: brand-new (stubbed) Spark session, same storage.
    from core.spark_engine import SparkExecutionEngine
    fresh_engine = SparkExecutionEngine(app_module.settings)
    assert len(fresh_engine.spark.tables) == 0

    app_module.agent.spark_engine = fresh_engine
    app_module._rehydrate_from_storage()

    assert len(fresh_engine.spark.tables) == 1


def test_null_values_in_result_are_returned_as_json_null_not_a_crash(client, fake_llm_response):
    """A row shorter than its header (or any genuinely missing value)
    produces NaN in the pandas result. Starlette's default JSON encoder
    rejects NaN outright (ValueError), so it must be converted to JSON
    `null` before the response is built, not crash the endpoint."""
    # Row 2 is missing its `country` value -> pandas fills it with NaN.
    _upload(client, b"id,name,country\n1,alice,USA\n2,bob\n", "c.csv", "customers")

    resp = client.post("/analyze", data={"query": "show everyone", "session_id": "s1"})
    assert resp.status_code == 200, resp.text
    rows = resp.json()["result"]
    assert any(row.get("country") is None for row in rows), rows
