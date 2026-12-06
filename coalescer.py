"""Share live origin reads without keeping a cache of completed reads."""
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from threading import RLock
from urllib.parse import urlsplit


MAX_BODY = 65536


@dataclass(frozen=True)
class Reply:
    status: int
    body: bytes


class Busy(RuntimeError):
    pass


class OriginUnavailable(OSError):
    pass


class Observation:
    def __init__(self, result):
        self._result = result

    def read(self, timeout=None):
        return self._result.result(timeout)


class Coalescer:
    def __init__(self, origin, *, capacity=4):
        if type(capacity) is not int or capacity < 1:
            raise ValueError('capacity must be positive')
        self._origin = origin
        self._capacity = capacity
        self._lock = RLock()
        self._pending = {}
        self._closed = False
        self._pool = ThreadPoolExecutor(max_workers=capacity)

    def _read(self, path):
        conn = HTTPConnection(*self._origin, timeout=3)
        try:
            conn.request('GET', path)
            with conn.getresponse() as response:
                body = response.read(MAX_BODY + 1)
                if len(body) > MAX_BODY or response.length not in (None, 0):
                    raise OriginUnavailable('oversized or incomplete response')
                return Reply(response.status, body)
        except (OSError, HTTPException) as error:
            raise OriginUnavailable('origin read failed') from error
        finally:
            conn.close()

    def join(self, path):
        if (not isinstance(path, str) or not path.startswith('/') or path.startswith('//')
                or any(ord(c) < 33 or ord(c) > 126 for c in path) or urlsplit(path).fragment):
            raise ValueError('expected an absolute ASCII path and optional query')
        with self._lock:
            if self._closed:
                raise RuntimeError('coalescer is closed')
            current = self._pending.get(path)
            if current is not None:
                return Observation(current)
            if len(self._pending) >= self._capacity:
                raise Busy('all origin slots are occupied')
            result = Future()
            self._pending[path] = result
            try:
                self._pool.submit(self._deliver, path, result)
            except BaseException:
                del self._pending[path]
                raise
            return Observation(result)

    def _deliver(self, path, result):
        try:
            reply = self._read(path)
        except BaseException as error:
            with self._lock:
                del self._pending[path]
                result.set_exception(error)
        else:
            with self._lock:
                del self._pending[path]
                result.set_result(reply)

    def close(self):
        with self._lock:
            self._closed = True
        self._pool.shutdown(wait=True)
