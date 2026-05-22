# Simple Event Loop

![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)
![Tests: 4 passed](https://img.shields.io/badge/tests-4%20passed-brightgreen)
![Dependencies: stdlib only](https://img.shields.io/badge/dependencies-stdlib%20only-lightgrey)

A minimal, dependency-free event loop engine built from scratch in Python — designed to process events sequentially in a single thread without blocking, with optional asyncio bridge for non-blocking I/O.

---

## Table of Contents

1. [Abstract](#1-abstract)
2. [Motivation & Learning Objectives](#2-motivation--learning-objectives)
3. [System Architecture](#3-system-architecture)
4. [Implementation](#4-implementation)
5. [Concurrency Model](#5-concurrency-model)
6. [Async Bridge](#6-async-bridge)
7. [Comparison with Alternative Approaches](#7-comparison-with-alternative-approaches)
8. [Limitations](#8-limitations)
9. [Future Work](#9-future-work)
10. [Project Structure](#10-project-structure)
11. [Quickstart](#11-quickstart)
12. [Running Tests](#12-running-tests)
13. [Dependencies](#13-dependencies)
14. [References](#14-references)

---

## 1. Abstract

This project implements a complete event loop engine from scratch in Python using only the standard library. The system processes typed events from a FIFO queue in a single thread, dispatching each event to all registered callbacks in registration order.

An asyncio bridge (`async_bridge.py`) extends the model to support non-blocking I/O: coroutines run in isolated daemon threads and emit their results back into the loop as events, allowing I/O-bound work to proceed without stalling the main dispatch loop.

**Key insight:** A single-threaded event loop achieves high I/O concurrency not by parallelising computation, but by deferring I/O waits to the operating system and resuming via callbacks — the same design used in Python's `asyncio`, Node.js's libuv, and professional trading system event engines.

---

## 2. Motivation & Learning Objectives

Most event-driven frameworks (Python `asyncio`, Node.js EventEmitter, RxPY) abstract away the mechanics of queue management, handler registration, and dispatch. This project builds the full loop from scratch to answer:

1. **Engineering:** What is the minimum viable implementation of an event loop, and what properties must it have to be correct?
2. **Concurrency:** How does a single-threaded loop achieve non-blocking behaviour without `async/await` syntax?
3. **Thread safety:** Under concurrent `emit()` calls from multiple threads, how does `queue.Queue` protect against race conditions?
4. **Extensibility:** How can synchronous dispatch integrate cleanly with asyncio coroutines without blocking the loop?

The implementation is intentionally simple — no metaclass magic, no decorators, no dependency injection. Every design decision is visible in the source.

---

## 3. System Architecture

### 3.1 Publish-Subscribe Pattern

The loop implements a **publish-subscribe (pub/sub) event pattern**. Event producers (`emit()`) are fully decoupled from event consumers (`on()`). Neither side knows about the other — they communicate only through the central queue.

This decoupling enables:

- **Testability:** handlers can be tested in isolation by directly calling `_dispatch()` with mock data
- **Multiple consumers:** any number of handlers can subscribe to the same event type without producers changing
- **Extensibility:** new event types and handlers are added without modifying existing code

### 3.2 Component Diagram

```
┌─────────────────────────────────────────────────────┐
│                    SimpleEventLoop                  │
│                                                     │
│   emit()           Event Queue            run()     │
│  ┌───────┐       ┌──────────────────┐   ┌────────┐  │
│  │ Any   │──put─▶│ (type, data)     │   │ while  │  │
│  │thread │       │ (type, data)     │◀──│running │  │
│  └───────┘       │ (type, data) ... │get│        │  │
│                  └──────────────────┘   └───┬────┘  │
│                                             │       │
│                                      _dispatch()    │
│                                             │       │
│                  handlers registry          ▼       │
│                 ┌─────────────────────────────────┐ │
│                 │ "price_tick" → [cb1, cb2]        │ │
│                 │ "order_fill" → [cb3]             │ │
│                 │ "async_result" → [cb4]           │ │
│                 └─────────────────────────────────┘ │
└─────────────────────────────────────────────────────┘
```

### 3.3 Event Lifecycle

Every event follows the same path:

```
1. emit(event_type, data)
     └─► queue.put((event_type, data))          # thread-safe enqueue

2. run() — main loop tick
     └─► queue.get(timeout=0.1)                 # blocks up to 100ms
     └─► _dispatch(event_type, data)

3. _dispatch(event_type, data)
     └─► for callback in handlers[event_type]:
             callback(data)                     # called positionally, in order

4. stop()
     └─► running = False
     └─► loop exits on next iteration (≤ 0.1s)
```

---

## 4. Implementation

### 4.1 Core — `SimpleEventLoop`

Defined in `event_loop/core.py`. Three internal data structures:

| Attribute | Type | Role |
|-----------|------|------|
| `event_queue` | `queue.Queue` | FIFO buffer; `put()` and `get()` are both thread-safe |
| `running` | `bool` | Lifecycle flag; set to `False` by `stop()` to break the loop |
| `handlers` | `dict[str, list[Callable]]` | Registry mapping event type strings to ordered callback lists |

**`on(event_type, callback)`**

Registers a callback for an event type. Multiple calls with the same `event_type` append to the list — handlers fire in registration order. No deduplication.

```python
def on(self, event_type, callback):
    if event_type not in self.handlers:
        self.handlers[event_type] = []
    self.handlers[event_type].append(callback)
```

**`emit(event_type, data=None)`**

Enqueues a `(type, data)` tuple. Safe to call from any thread at any time — `queue.Queue.put()` acquires an internal lock.

```python
def emit(self, event_type, data=None):
    self.event_queue.put((event_type, data))
```

**`run()`**

The main loop. Blocks on `queue.get(timeout=0.1)` — the 0.1s timeout is the polling interval that allows `stop()` to take effect within one cycle. On `queue.Empty`, it continues without action.

```python
def run(self):
    self.running = True
    while self.running:
        try:
            event_type, data = self.event_queue.get(timeout=0.1)
            self._dispatch(event_type, data)
        except queue.Empty:
            continue
```

**`_dispatch(event_type, data)`**

Iterates all registered callbacks for the event type and calls each with `data` as a positional argument. If no handlers are registered for a type, `dict.get()` returns `[]` — no exception is raised.

```python
def _dispatch(self, event_type, data):
    for callback in self.handlers.get(event_type, []):
        callback(data)
```

**`stop()`**

Sets `running = False`. The loop exits on its next iteration — within at most one `queue.get` timeout (≤ 0.1s).

---

### 4.2 Public API — `__init__.py`

`event_loop/__init__.py` exports only `SimpleEventLoop`:

```python
from event_loop.core import SimpleEventLoop
__all__ = ["SimpleEventLoop"]
```

Consumers import as:

```python
from event_loop import SimpleEventLoop
```

---

### 4.3 Async Bridge — `run_in_loop`

Defined in `event_loop/async_bridge.py`. Enables asyncio coroutines to integrate with the synchronous event loop.

| Event emitted | When |
|--------------|------|
| `"async_result"` | Coroutine returned successfully; `data` is the return value |
| `"async_error"` | Coroutine raised an exception; `data` is the exception object |

Full implementation:

```python
def run_in_loop(event_loop, coro):
    async def _run():
        try:
            result = await coro
            event_loop.emit("async_result", result)
        except Exception as exc:
            event_loop.emit("async_error", exc)

    def _thread():
        asyncio.run(_run())

    t = threading.Thread(target=_thread, daemon=True)
    t.start()
    return t
```

Each call spawns one daemon thread with its own `asyncio` event loop. The thread lifecycle is self-contained — it terminates when the coroutine completes.

---

### 4.4 Examples — `examples.py`

Runnable demo (`event_loop/examples.py`) that demonstrates:

- Two handlers registered on the same event type (`price_tick`)
- One handler on a different event type (`order_fill`)
- Running the loop in a background daemon thread
- Clean shutdown via `stop()` after 1 second

```python
loop = SimpleEventLoop()

loop.on("price_tick", lambda d: print(f"Price: {d['price']}"))
loop.on("price_tick", check_signal)     # second handler, same event
loop.on("order_fill", lambda d: print(f"Filled order {d['id']} qty={d['qty']}"))

loop.emit("price_tick", {"symbol": "XAUUSD", "price": 3320.5})
loop.emit("price_tick", {"symbol": "EURUSD", "price": 1.085})
loop.emit("order_fill", {"id": 42, "qty": 1})

t = threading.Thread(target=loop.run, daemon=True)
t.start()
time.sleep(1.0)
loop.stop()
t.join(timeout=0.5)
```

Expected output:

```
Price: 3320.5
  Signal check: XAUUSD @ 3320.5
Price: 1.085
  Signal check: EURUSD @ 1.085
Filled order 42 qty=1
Loop stopped.
```

---

## 5. Concurrency Model

### 5.1 Single-Threaded Dispatch

All handlers execute on the thread that called `run()`. This means:

- No race conditions between handlers — they never run concurrently
- Handler execution order within a single event is deterministic (registration order)
- A slow handler blocks subsequent event processing

**Implication:** handlers must be fast. Long-running I/O inside a handler stalls the entire loop. Use the async bridge for any I/O-bound work.

### 5.2 Thread-Safe `emit()`

`emit()` is safe to call from any thread because `queue.Queue` uses an internal `threading.Lock` on both `put()` and `get()`. Multiple threads can emit simultaneously without data corruption or lost events.

```
Thread A: emit("price_tick", {...})  ─┐
Thread B: emit("order_fill", {...})  ─┼──▶ queue.Queue (lock-protected) ──▶ run()
Thread C: emit("price_tick", {...})  ─┘
```

### 5.3 Stop Latency

After `stop()` sets `running = False`, the loop exits within one polling cycle:

```
Worst case: stop() called immediately after queue.get() begins blocking
  → waits up to timeout=0.1s for queue.Empty
  → checks while self.running → False → exits
  → guaranteed exit ≤ 100ms
```

The test `test_stop_exits_loop_within_200ms` verifies this with a 200ms threshold, giving 100ms headroom for OS scheduling jitter.

---

## 6. Async Bridge

### 6.1 The Blocking Problem

A handler that calls blocking I/O stalls the loop:

```
# BAD — blocks the entire event loop for 2 seconds
def on_price_tick(data):
    price = requests.get("https://api.example.com/price").json()  # 2s wait
    process(price)
```

While this handler runs, no other events are processed.

### 6.2 The Bridge Solution

Offload I/O to a daemon thread running its own asyncio loop. When the I/O completes, the result is emitted back into the main loop as a new event:

```python
import asyncio
from event_loop import SimpleEventLoop
from event_loop.async_bridge import run_in_loop

async def fetch_price(symbol):
    await asyncio.sleep(0.1)   # non-blocking I/O wait
    return {"symbol": symbol, "price": 3320.5}

loop = SimpleEventLoop()
loop.on("async_result", lambda d: print(f"Got result: {d}"))
loop.on("async_error",  lambda e: print(f"Error: {e}"))

# returns immediately — coroutine runs in background
run_in_loop(loop, fetch_price("XAUUSD"))
```

### 6.3 Multiple Concurrent Coroutines

Each `run_in_loop()` call spawns an independent daemon thread. Coroutines run concurrently across threads while handlers always execute sequentially on the loop thread:

```python
# All three start simultaneously — none blocks the loop
run_in_loop(loop, fetch_price("XAUUSD"))
run_in_loop(loop, fetch_price("EURUSD"))
run_in_loop(loop, fetch_price("BTCUSD"))
# Results arrive as "async_result" events as each coroutine completes
```

---

## 7. Comparison with Alternative Approaches

| Approach | Concurrency | Memory | Complexity | Suitable for |
|----------|-------------|--------|------------|--------------|
| **Event Loop (this project)** | High (I/O-bound) | Very low | Medium | Network feeds, trading signals, UI events |
| `asyncio` (Python stdlib) | High (I/O-bound) | Low | High | Full async applications, HTTP servers |
| Multi-threading (`threading`) | Medium (GIL-limited) | High | High | Partially CPU-bound work |
| Multi-processing (`multiprocessing`) | High (CPU-bound) | Very high | Very high | Parallel backtests, data processing |
| Synchronous (sequential) | None | Very low | Very low | Simple scripts, CLI tools |

**When to choose this implementation over `asyncio`:**

- You want to understand event loop mechanics without framework magic
- Your codebase is synchronous and you need one centralised event dispatcher
- You want `emit()` available from non-async contexts without `asyncio.run_coroutine_threadsafe()`

---

## 8. Limitations

**Dispatch model:**

- **Single-threaded handlers** — one slow handler blocks all subsequent events. There is no per-handler timeout or watchdog.
- **No event priorities** — all events are treated equally; there is no mechanism to process critical events ahead of normal ones.
- **No event history** — emitted events are consumed and discarded. There is no replay, persistence, or audit log.
- **No wildcard subscriptions** — handlers must register against exact event type strings. Glob patterns (`price_*`) are not supported.

**Error handling:**

- **No handler isolation** — an unhandled exception inside a callback propagates up through `_dispatch()` and crashes the loop. Production use requires `try/except` inside each handler.
- **No dead-letter queue** — events emitted with no registered handler are silently dropped.

**Async bridge:**

- **Per-coroutine thread overhead** — each `run_in_loop()` call spawns a new OS thread. For very high concurrency (thousands of concurrent coroutines), a shared asyncio event loop would be more efficient.
- **Result ordering not guaranteed** — `async_result` events arrive in completion order, not launch order.
- **No cancellation** — once a coroutine is running, it cannot be cancelled from the loop.

---

## 9. Future Work

| Enhancement | Description | Complexity |
|-------------|-------------|------------|
| Handler error isolation | Wrap each callback in `try/except`; emit `"handler_error"` events on failure | Low |
| Event priorities | Replace `queue.Queue` with `queue.PriorityQueue`; add a `priority` parameter to `emit()` | Low |
| Wildcard subscriptions | Support `loop.on("price_*", cb)` with `fnmatch` pattern matching | Low |
| Once-only handlers | `loop.once(event_type, cb)` — auto-unregisters after first fire | Low |
| Handler removal | `loop.off(event_type, callback)` to unregister a specific callback | Low |
| Event history / replay | Optional ring buffer of last N events per type, with `replay()` method | Medium |
| Shared asyncio bridge | Single background asyncio loop for all coroutines instead of one thread per coroutine | Medium |
| Typed events | Replace `(str, Any)` tuples with dataclasses for IDE autocomplete and type safety | Medium |
| Middleware / interceptors | Pre/post-dispatch hooks for logging, metrics, or event transformation | Medium |
| Backpressure | Block or drop `emit()` calls when queue exceeds a configurable size limit | Medium |

---

## 10. Project Structure

```
Simple Event Loop/
│
├── event_loop/
│   ├── __init__.py          # Public API — exports SimpleEventLoop
│   ├── core.py              # SimpleEventLoop class (queue, handlers, run/stop/emit)
│   ├── async_bridge.py      # run_in_loop(loop, coro) — asyncio integration
│   └── examples.py          # Runnable demo with price_tick and order_fill events
│
├── tests/
│   └── test_event_loop.py   # 4 pytest tests — correctness, safety, and timing
│
└── README.md
```

---

## 11. Quickstart

**Prerequisites:** Python 3.10+. No third-party packages required.

```bash
# Clone and enter project
git clone <repo-url>
cd "Simple Event Loop"

# Run the demo
python3 -m event_loop.examples
```

Expected output:

```
Price: 3320.5
  Signal check: XAUUSD @ 3320.5
Price: 1.085
  Signal check: EURUSD @ 1.085
Filled order 42 qty=1
Loop stopped.
```

**Basic usage in your own code:**

```python
import threading
from event_loop import SimpleEventLoop

loop = SimpleEventLoop()

# Register handlers
loop.on("price_tick", lambda d: print(f"Price: {d['price']}"))
loop.on("price_tick", lambda d: check_signal(d))   # multiple handlers per type
loop.on("order_fill", lambda d: print(f"Filled: {d}"))

# Emit events (safe from any thread)
loop.emit("price_tick", {"symbol": "XAUUSD", "price": 3320.5})
loop.emit("order_fill", {"id": 42, "qty": 1})

# Run loop in background thread
t = threading.Thread(target=loop.run, daemon=True)
t.start()

# ... application runs ...

loop.stop()
t.join(timeout=0.5)
```

---

## 12. Running Tests

```bash
python3 -m pytest tests/ -v
```

Expected output:

```
platform darwin -- Python 3.14.2, pytest-8.3.3
collected 4 items

tests/test_event_loop.py::test_multiple_handlers_fire_in_order    PASSED
tests/test_event_loop.py::test_unknown_event_type_silently_ignored PASSED
tests/test_event_loop.py::test_stop_exits_loop_within_200ms       PASSED
tests/test_event_loop.py::test_emit_from_separate_thread_is_safe  PASSED

4 passed in 0.64s
```

### Test Descriptions

| Test | What it verifies |
|------|-----------------|
| `test_multiple_handlers_fire_in_order` | All registered callbacks for an event type execute in registration order with the correct data |
| `test_unknown_event_type_silently_ignored` | Emitting an event with no registered handler raises no exception |
| `test_stop_exits_loop_within_200ms` | `stop()` causes the loop thread to exit within the 200ms timing guarantee |
| `test_emit_from_separate_thread_is_safe` | 10 concurrent threads calling `emit()` simultaneously produce no lost or duplicated events |

---

## 13. Dependencies

This project uses the Python standard library only. No `pip install` required.

| Module | Version | Purpose |
|--------|---------|---------|
| `queue` | stdlib | Thread-safe FIFO queue for event buffering |
| `threading` | stdlib | Daemon threads for running the loop and async bridge |
| `asyncio` | stdlib | Asyncio event loop inside `run_in_loop()` daemon threads |
| `pytest` | ≥ 7.0 | Test runner (dev only) |

---

## 14. References

- Python Software Foundation. (2024). *`queue` — A synchronized queue class*. Python 3 documentation.
- Python Software Foundation. (2024). *`asyncio` — Asynchronous I/O*. Python 3 documentation.
- Gamma, E., Helm, R., Johnson, R., & Vlissides, J. (1994). *Design Patterns: Elements of Reusable Object-Oriented Software*. Addison-Wesley. (Observer pattern, pp. 293–303)
- Halls-Moore, M. (2016). *Successful Algorithmic Trading*. QuantStart. (Event-driven backtesting architecture)
- Node.js Foundation. (2024). *The Node.js Event Loop, Timers, and `process.nextTick()`*. nodejs.org.

---

## License

MIT License — see LICENSE file for details.
