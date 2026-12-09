from concurrent.futures import ThreadPoolExecutor

from t3_im_gateway.models import BindMode, ChatType, Platform, RouteBinding, TrackedRun
from t3_im_gateway.state import StateStore


def test_binding_slot_metadata_and_dedupe_persist(tmp_path):
    path = tmp_path / "state" / "gateway.db"
    store = StateStore(path)
    store.init_db()
    assert store.get_binding("channel") is None
    binding = store.upsert_binding(RouteBinding(
        channel_key="channel", platform=Platform.FEISHU, chat_type=ChatType.DM, chat_id="chat",
    ))
    assert binding.bind_mode == BindMode.INDEPENDENT
    binding.active_thread_id = "example"
    store.upsert_binding(binding)
    slot = store.get_shared_slot()
    assert slot.thread_id is None
    slot.thread_id = "shared"
    store.update_shared_slot(slot)
    store.set_meta("example", "first")
    store.set_meta("example", "second")
    assert store.record_message_seen("feishu", "message")
    assert store.record_message_seen("weixin", "message")
    store.close()

    reopened = StateStore(path)
    try:
        assert reopened.get_binding("channel") == binding
        assert reopened.get_shared_slot() == slot
        assert reopened.get_meta("example") == "second"
        assert not reopened.record_message_seen("feishu", "message")
    finally:
        reopened.close()


def test_active_and_pending_run_state(tmp_path):
    store = StateStore(tmp_path / "gateway.db")
    run = TrackedRun(thread_id="thread", channel_key="channel", platform=Platform.WEIXIN, chat_id="chat")
    first = store.add_tracked_run(run.model_copy(update={"pending_request_id": "request-one"}))
    latest = store.add_tracked_run(run.model_copy(update={"pending_request_id": "request-two"}))
    other = store.add_tracked_run(run.model_copy(update={"channel_key": "other"}))
    assert store.list_active_tracked_runs() == [first, latest, other]
    assert store.get_latest_pending_run("channel") == latest
    latest.notified_terminal = True
    store.update_tracked_run(latest)
    assert store.get_latest_pending_run("channel") == first
    first.pending_request_id = None
    store.update_tracked_run(first)
    assert store.get_latest_pending_run("channel") is None
    assert store.list_active_tracked_runs() == [first, other]
    store.close()


def test_dedupe_is_atomic_across_threads(tmp_path):
    store = StateStore(tmp_path / "gateway.db")
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: store.record_message_seen("feishu", "message"), range(20)))
    assert sum(results) == 1
    store.close()
