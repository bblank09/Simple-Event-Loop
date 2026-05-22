import threading
import time

from event_loop import SimpleEventLoop


def check_signal(data):
    symbol = data.get("symbol", "?")
    price = data.get("price", 0)
    print(f"  Signal check: {symbol} @ {price}")


def main():
    loop = SimpleEventLoop()

    loop.on("price_tick", lambda d: print(f"Price: {d['price']}"))
    loop.on("price_tick", check_signal)
    loop.on("order_fill", lambda d: print(f"Filled order {d['id']} qty={d['qty']}"))

    loop.emit("price_tick", {"symbol": "XAUUSD", "price": 3320.5})
    loop.emit("price_tick", {"symbol": "EURUSD", "price": 1.085})
    loop.emit("order_fill", {"id": 42, "qty": 1})

    t = threading.Thread(target=loop.run, daemon=True)
    t.start()

    time.sleep(1.0)
    loop.stop()
    t.join(timeout=0.5)
    print("Loop stopped.")


if __name__ == "__main__":
    main()
