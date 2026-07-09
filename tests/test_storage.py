import os

from core.storage import Storage


def test_uploads_are_tenant_scoped(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.record_upload("tenant-a", "customers", "/tmp/a.csv", "2026-01-01T00:00:00")
    store.record_upload("tenant-b", "customers", "/tmp/b.csv", "2026-01-01T00:00:00")

    assert store.get_uploads("tenant-a") == {"customers": "/tmp/a.csv"}
    assert store.get_uploads("tenant-b") == {"customers": "/tmp/b.csv"}


def test_get_all_uploads_returns_every_tenant(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.record_upload("tenant-a", "t1", "/tmp/a.csv", "2026-01-01T00:00:00")
    store.record_upload("tenant-b", "t2", "/tmp/b.csv", "2026-01-01T00:00:00")
    assert len(store.get_all_uploads()) == 2


def test_history_is_ordered_and_tenant_scoped(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.append_history("tenant-a", "s1", "q1", "SELECT 1", "[]", "2026-01-01T00:00:01")
    store.append_history("tenant-a", "s1", "q2", "SELECT 2", "[]", "2026-01-01T00:00:02")
    store.append_history("tenant-b", "s1", "other", "SELECT 3", "[]", "2026-01-01T00:00:01")

    hist_a = store.get_history("tenant-a", "s1")
    assert [h["question"] for h in hist_a] == ["q1", "q2"]
    assert len(store.get_history("tenant-b", "s1")) == 1


def test_storage_survives_reopening_same_db_file(tmp_path):
    db_path = str(tmp_path / "test.db")
    store1 = Storage(db_path)
    store1.record_upload("tenant-a", "customers", "/tmp/a.csv", "2026-01-01T00:00:00")

    store2 = Storage(db_path)  # simulates a process restart against the same file
    assert store2.get_uploads("tenant-a") == {"customers": "/tmp/a.csv"}


def test_cache_hit_and_miss(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    assert store.get_cached_result("tenant-a", "how many rows?") is None

    store.set_cached_result("tenant-a", "how many rows?", "SELECT COUNT(*)", "counting", '[{"n": 5}]', "2026-01-01T00:00:00")
    cached = store.get_cached_result("tenant-a", "how many rows?")
    assert cached["sql"] == "SELECT COUNT(*)"
    assert cached["reasoning"] == "counting"
    assert cached["result_json"] == '[{"n": 5}]'


def test_cache_is_tenant_scoped(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.set_cached_result("tenant-a", "q", "SELECT 1", "r", "[]", "2026-01-01T00:00:00")
    assert store.get_cached_result("tenant-b", "q") is None


def test_invalidate_cache_clears_only_that_tenant(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.set_cached_result("tenant-a", "q", "SELECT 1", "r", "[]", "2026-01-01T00:00:00")
    store.set_cached_result("tenant-b", "q", "SELECT 1", "r", "[]", "2026-01-01T00:00:00")

    store.invalidate_cache("tenant-a")

    assert store.get_cached_result("tenant-a", "q") is None
    assert store.get_cached_result("tenant-b", "q") is not None
