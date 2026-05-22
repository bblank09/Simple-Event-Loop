import queue


class SimpleEventLoop:
    def __init__(self):
        self.event_queue = queue.Queue()
        self.running = False
        self.handlers = {}

    def on(self, event_type, callback):
        if event_type not in self.handlers:
            self.handlers[event_type] = []
        self.handlers[event_type].append(callback)

    def emit(self, event_type, data=None):
        self.event_queue.put((event_type, data))

    def run(self):
        self.running = True
        while self.running:
            try:
                event_type, data = self.event_queue.get(timeout=0.1)
                self._dispatch(event_type, data)
            except queue.Empty:
                continue

    def _dispatch(self, event_type, data):
        for callback in self.handlers.get(event_type, []):
            callback(data)

    def stop(self):
        self.running = False
