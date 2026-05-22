import asyncio
import threading


def run_in_loop(event_loop, coro):
    """Run coro in a background asyncio loop; emit 'async_result' or 'async_error' into event_loop when done."""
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
