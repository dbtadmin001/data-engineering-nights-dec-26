from __future__ import annotations

import threading
from collections import OrderedDict
from time import monotonic
from typing import Any


class TtlCache:
    def __init__(self, maximum_entries: int = 256) -> None:
        self.maximum_entries = maximum_entries
        self._values: OrderedDict[str, tuple[float, Any]] = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key: str) -> Any | None:
        with self._lock:
            item = self._values.get(key)
            if item is None or item[0] <= monotonic():
                self._values.pop(key, None)
                return None
            self._values.move_to_end(key)
            return item[1]

    def put(self, key: str, value: Any, ttl_seconds: float) -> None:
        if ttl_seconds <= 0:
            return
        with self._lock:
            self._values[key] = (monotonic() + ttl_seconds, value)
            self._values.move_to_end(key)
            while len(self._values) > self.maximum_entries:
                self._values.popitem(last=False)
