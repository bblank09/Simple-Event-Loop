import threading
import time

import pytest

from event_loop import SimpleEventLoop


def test_multiple_handlers_fire_in_order():
    loop = SimpleEventLoop()
    results = []

    loop.on("evt", lambda d: results.append(("first", d)))
    loop.on("evt", lambda d: results.append(("second", d)))
    loop.emit("evt", 42)

    t = threading.Thread(target=loop.run, daemon=True)
    t.start()
    time.sleep(0.15)
    loop.stop()
    t.join(timeout=0.5)

    assert results == [("first", 42), ("second", 42)]


def test_unknown_event_type_silently_ignored():
    loop = SimpleEventLoop()
    loop.emit("no_handler_for_this", {"x": 1})

    t = threading.Thread(target=loop.run, daemon=True)
    t.start()
    time.sleep(0.05)
    loop.stop()
    t.join(timeout=0.5)
    # No exception raised = pass


def test_stop_exits_loop_within_200ms():
    loop = SimpleEventLoop()

    t = threading.Thread(target=loop.run, daemon=True)
    t.start()
    time.sleep(0.05)

    start = time.monotonic()
    loop.stop()
    t.join(timeout=0.5)
    elapsed = time.monotonic() - start

    assert not t.is_alive(), "loop thread should have exited"
    assert elapsed < 0.2, f"loop took {elapsed:.3f}s to stop, expected < 0.2s"


def test_emit_from_separate_thread_is_safe():
    loop = SimpleEventLoop()
    results = []
    loop.on("threaded", lambda d: results.append(d))

    t = threading.Thread(target=loop.run, daemon=True)
    t.start()

    emitters = [
        threading.Thread(target=loop.emit, args=("threaded", i), daemon=True)
        for i in range(10)
    ]
    for e in emitters:
        e.start()
    for e in emitters:
        e.join()

    time.sleep(0.15)
    loop.stop()
    t.join(timeout=0.5)

    assert sorted(results) == list(range(10))
