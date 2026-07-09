from core.storage import Storage


def test_record_and_get_uploads(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.record_upload("customers", "/tmp/a.csv", "2026-01-01T00:00:00")
    store.record_upload("orders", "/tmp/b.csv", "2026-01-01T00:00:00")

    assert store.get_uploads() == {"customers": "/tmp/a.csv", "orders": "/tmp/b.csv"}


def test_reupload_replaces_the_same_table(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.record_upload("customers", "/tmp/a.csv", "2026-01-01T00:00:00")
    store.record_upload("customers", "/tmp/a_v2.csv", "2026-01-01T00:00:01")

    assert store.get_uploads() == {"customers": "/tmp/a_v2.csv"}


def test_get_all_uploads_returns_every_table(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.record_upload("t1", "/tmp/a.csv", "2026-01-01T00:00:00")
    store.record_upload("t2", "/tmp/b.csv", "2026-01-01T00:00:00")
    assert len(store.get_all_uploads()) == 2


def test_history_is_ordered_and_scoped_by_session_id(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.append_history("s1", "q1", "SELECT 1", "[]", "2026-01-01T00:00:01")
    store.append_history("s1", "q2", "SELECT 2", "[]", "2026-01-01T00:00:02")
    store.append_history("s2", "other", "SELECT 3", "[]", "2026-01-01T00:00:01")

    hist_s1 = store.get_history("s1")
    assert [h["question"] for h in hist_s1] == ["q1", "q2"]
    assert len(store.get_history("s2")) == 1


def test_storage_survives_reopening_same_db_file(tmp_path):
    db_path = str(tmp_path / "test.db")
    store1 = Storage(db_path)
    store1.record_upload("customers", "/tmp/a.csv", "2026-01-01T00:00:00")

    store2 = Storage(db_path)  # simulates a process restart against the same file
    assert store2.get_uploads() == {"customers": "/tmp/a.csv"}


def test_cache_hit_and_miss(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    assert store.get_cached_result("how many rows?") is None

    store.set_cached_result("how many rows?", "SELECT COUNT(*)", "counting", '[{"n": 5}]', "2026-01-01T00:00:00")
    cached = store.get_cached_result("how many rows?")
    assert cached["sql"] == "SELECT COUNT(*)"
    assert cached["reasoning"] == "counting"
    assert cached["result_json"] == '[{"n": 5}]'


def test_invalidate_cache_clears_everything(tmp_path):
    store = Storage(str(tmp_path / "test.db"))
    store.set_cached_result("q1", "SELECT 1", "r", "[]", "2026-01-01T00:00:00")
    store.set_cached_result("q2", "SELECT 2", "r", "[]", "2026-01-01T00:00:00")

    store.invalidate_cache()

    assert store.get_cached_result("q1") is None
    assert store.get_cached_result("q2") is None
