"""Share live origin reads without keeping a cache of completed reads.

Routing is generation based.  Every successful ``switch_origin`` moves the
coalescer to a new generation: reads accepted afterwards go to the new
address while reads already in flight keep the address they were accepted
with.  Normal (``join``) and manifest verified (``join_verified``) reads use
separate coalescing namespaces, and the probe used by ``switch_origin``
consumes one of the shared capacity slots.

Verified reads may stitch a broken first response from the currently accepted
backup origin, reusing an overlapping same-manifest new read's first full
response or issuing at most one precise single-range suffix GET.
"""
from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
from re import fullmatch
from threading import Event, RLock
from time import monotonic
from urllib.parse import urlsplit


MAX_BODY = 65536
_SHA256_HEX_LEN = 64

# Per-socket operation bound.  Test origins are event-driven and release their
# blocked handlers on demand; the bound only prevents a dead origin from
# stalling close() forever.
SOCKET_TIMEOUT = 10.0

# How long a continuation may wait for an overlapping new read's first GET to
# settle.  The overlapping worker's own socket reads are bounded by
# SOCKET_TIMEOUT, so this only covers scheduling slack.
FIRST_RESPONSE_WAIT = SOCKET_TIMEOUT + 5.0


@dataclass(frozen=True)
class Reply:
    status: int
    body: bytes


class Busy(RuntimeError):
    """All capacity slots are occupied by outstanding work."""


class OriginUnavailable(OSError):
    """The origin could not provide a response satisfying the contract."""


class Observation:
    def __init__(self, result):
        self._result = result

    def read(self, timeout=None):
        return self._result.result(timeout)


class _Truncated(Exception):
    """The first GET returned the declared status/length but the body ended early."""

    def __init__(self, prefix, etag):
        super().__init__('truncated origin body')
        self.prefix = prefix
        self.etag = etag


@dataclass
class FirstResponse:
    """Outcome of a verified work's first (full) GET."""

    status: int | None = None
    etag: str | None = None
    declared_length: int | None = None
    prefix: bytes = b''
    body: bytes | None = None
    complete: bool = False
    verified: bool = False
    failed: bool = False
    ended_at: float = 0.0


class _Work:
    """One coalesced unit of work occupying a capacity slot."""

    __slots__ = ('key', 'future', 'origin', 'accepted_at', 'started_at',
                 'ended_at', 'first', 'first_done')

    def __init__(self, key, future, origin):
        self.key = key
        self.future = future
        self.origin = origin
        self.accepted_at = monotonic()
        self.started_at = None
        self.ended_at = None
        self.first = None
        # Set once the work's initial full GET has settled (returned or broke),
        # before any continuation/refetch of that same work runs.
        self.first_done = Event()


def _valid_path(path):
    return (
        isinstance(path, str)
        and path.startswith('/')
        and not path.startswith('//')
        and all(33 <= ord(c) <= 126 for c in path)
        and urlsplit(path).fragment == ''
    )


def _validate_path(path):
    if not _valid_path(path):
        raise ValueError('expected an absolute ASCII path and optional query')


def _validate_manifest(size, digest):
    # ``type(...) is int`` deliberately rejects bool (bool is a subclass of
    # int) as well as non-integer values.
    if type(size) is not int or size < 0 or size > MAX_BODY:
        raise ValueError('size must be an integer in [0, 65536]')
    if (not isinstance(digest, str) or len(digest) != _SHA256_HEX_LEN
            or any(c not in '0123456789abcdef' for c in digest)):
        raise ValueError('sha256 must be a 64-character lowercase hex string')


def _validate_origin(origin):
    if not isinstance(origin, (tuple, list)) or len(origin) != 2:
        raise ValueError('origin must be a (host, port) pair')
    host, port = origin
    if not isinstance(host, str) or host == '':
        raise ValueError('origin host must be a non-empty string')
    if type(port) is not int or port < 1 or port > 65535:
        raise ValueError('origin port must be an integer in [1, 65535]')
    return host, port


def _etag_matches_manifest(etag, digest):
    """Trusted origins advertise the quoted manifest digest as a strong ETag."""
    if not isinstance(etag, str):
        return False
    return etag.strip() == '"' + digest + '"'


class Coalescer:
    def __init__(self, origin, *, capacity=4):
        if type(capacity) is not int or capacity < 1:
            raise ValueError('capacity must be positive')
        self._origin = origin
        self._capacity = capacity
        self._lock = RLock()
        self._pending = {}
        # Verified works kept per manifest key so a later generation's
        # overlapping first full response remains discoverable after it ends.
        self._verified_history = {}
        self._generation = 0
        self._generations = {0: origin}
        self._closed = False
        self._probe_seq = 0
        self._pool = ThreadPoolExecutor(max_workers=capacity)

    # ------------------------------------------------------------------ paths

    def join(self, path):
        """Join or start a coalesced normal GET for ``path`` on the current gen."""
        _validate_path(path)
        with self._lock:
            if self._closed:
                raise RuntimeError('coalescer is closed')
            generation = self._generation
            key = ('normal', generation, path)
            current = self._pending.get(key)
            if current is not None:
                return Observation(current.future)
            if len(self._pending) >= self._capacity:
                raise Busy('all origin slots are occupied')
            result = Future()
            work = _Work(key, result, self._origin)
            self._pending[key] = work
            try:
                self._pool.submit(self._deliver_normal, work)
            except BaseException:
                self._pending.pop(key, None)
                raise
            return Observation(result)

    def join_verified(self, path, size, sha256):
        """Join or start a manifest-pinned verified read.

        Sharing is scoped to generation, path, byte size and digest.  The
        delivered reply is always HTTP 200 with the exact artifact bytes.
        """
        _validate_path(path)
        _validate_manifest(size, sha256)
        with self._lock:
            if self._closed:
                raise RuntimeError('coalescer is closed')
            generation = self._generation
            key = ('verified', generation, path, size, sha256)
            current = self._pending.get(key)
            if current is not None:
                return Observation(current.future)
            if len(self._pending) >= self._capacity:
                raise Busy('all origin slots are occupied')
            result = Future()
            work = _Work(key, result, self._origin)
            self._pending[key] = work
            self._verified_history.setdefault(key, []).append(work)
            try:
                self._pool.submit(self._deliver_verified, work)
            except BaseException:
                self._pending.pop(key, None)
                raise
            return Observation(result)

    def switch_origin(self, origin, probe_path, probe_size, probe_sha256):
        """Probe ``origin`` with a real GET and switch generation on success.

        Returns ``True`` only when the probe is a complete HTTP 200 whose
        length and SHA-256 match.  Every failure returns ``False`` and leaves
        the active routing untouched.  The probe reserves one capacity slot.
        """
        addr = _validate_origin(origin)
        _validate_path(probe_path)
        _validate_manifest(probe_size, probe_sha256)
        with self._lock:
            if self._closed:
                raise RuntimeError('coalescer is closed')
            if len(self._pending) >= self._capacity:
                raise Busy('all origin slots are occupied')
            self._probe_seq += 1
            key = ('probe', self._probe_seq)
            result = Future()
            work = _Work(key, result, addr)
            self._pending[key] = work
            try:
                self._pool.submit(
                    self._run_probe, work, addr, probe_path,
                    probe_size, probe_sha256)
            except BaseException:
                self._pending.pop(key, None)
                raise
        return result.result()

    def close(self):
        """Reject new entries and wait for every accepted unit of work."""
        with self._lock:
            self._closed = True
        self._pool.shutdown(wait=True)

    # ------------------------------------------------------------- completion

    def _finish(self, work, reply=None, error=None):
        with self._lock:
            self._pending.pop(work.key, None)
            work.ended_at = monotonic()
            if error is not None:
                work.future.set_exception(error)
            else:
                work.future.set_result(reply)

    # ------------------------------------------------------------ normal read

    def _read(self, path, origin):
        conn = HTTPConnection(origin[0], origin[1], timeout=SOCKET_TIMEOUT)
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

    def _deliver_normal(self, work):
        path = work.key[2]
        try:
            reply = self._read(path, work.origin)
        except BaseException as error:
            self._finish(work, error=error)
        else:
            self._finish(work, reply=reply)

    # ----------------------------------------------------------------- probe

    def _probe_once(self, addr, path, size, digest):
        conn = HTTPConnection(addr[0], addr[1], timeout=SOCKET_TIMEOUT)
        try:
            conn.request('GET', path)
            with conn.getresponse() as response:
                if response.status != 200:
                    return False
                body = response.read(MAX_BODY + 1)
                # A bounded read can return a short prefix on early EOF; the
                # response must have been fully consumed (like the normal read
                # path) before length/digest are considered.
                complete = response.length in (None, 0)
            if not complete or len(body) != size:
                return False
            return sha256(body).hexdigest() == digest
        except (OSError, HTTPException):
            return False
        finally:
            conn.close()

    def _run_probe(self, work, addr, path, size, digest):
        try:
            matched = self._probe_once(addr, path, size, digest)
        except BaseException:
            matched = False
        with self._lock:
            self._pending.pop(work.key, None)
            if matched and not self._closed:
                self._generation += 1
                self._origin = addr
                self._generations[self._generation] = addr
                outcome = True
            else:
                # Failed content, failed transport, or close() won the race
                # before the generation flip: keep the existing routing.
                outcome = False
            work.future.set_result(outcome)

    # ----------------------------------------------------------- verified read

    @staticmethod
    def _read_exact(response, total):
        """Accumulate up to ``total`` body bytes.

        Returns ``(data, complete)``.  A clean early EOF, a short read or a
        transport exception all surface as ``complete=False`` with the bytes
        that did arrive.
        """
        chunks = []
        received = 0
        while received < total:
            want = min(MAX_BODY, total - received)
            try:
                chunk = response.read(want)
            except (OSError, HTTPException):
                return b''.join(chunks), False
            if not chunk:
                return b''.join(chunks), False
            chunks.append(chunk)
            received += len(chunk)
        return b''.join(chunks), True

    def _deliver_verified(self, work):
        _, generation, path, size, digest = work.key
        work.started_at = monotonic()
        record = FirstResponse()
        work.first = record
        try:
            try:
                reply = self._verified_first_get(
                    work, path, size, digest, record)
            finally:
                # The first full GET has settled; continuations of *other*
                # works may now inspect its outcome without following this
                # work's own later refetch.
                work.first_done.set()
        except _Truncated as truncated:
            record.ended_at = monotonic()
            try:
                reply = self._continue_after_break(work, truncated)
            except BaseException as error:
                self._finish(work, error=error)
                return
            self._finish(work, reply=reply)
        except BaseException as error:
            record.failed = True
            record.ended_at = monotonic()
            self._finish(work, error=error)
        else:
            record.ended_at = monotonic()
            self._finish(work, reply=reply)

    def _verified_first_get(self, work, path, size, digest, record):
        addr = work.origin
        conn = HTTPConnection(addr[0], addr[1], timeout=SOCKET_TIMEOUT)
        try:
            try:
                conn.request('GET', path)
                response = conn.getresponse()
            except (OSError, HTTPException) as error:
                raise OriginUnavailable('verified origin read failed') from error

            record.status = response.status
            record.etag = response.getheader('ETag')
            declared_header = response.getheader('Content-Length')
            try:
                record.declared_length = (
                    int(declared_header) if declared_header is not None else None)
            except (TypeError, ValueError):
                record.declared_length = None

            if response.status != 200:
                raise OriginUnavailable(
                    'verified read expected HTTP 200, got %s' % response.status)
            if record.declared_length != size:
                # Continuation only applies when the 200 declared exactly the
                # manifest length but the body then broke.
                raise OriginUnavailable('declared length does not match manifest')

            data, complete = self._read_exact(response, size)
            record.prefix = data
            if not complete:
                record.complete = False
                raise _Truncated(prefix=data, etag=record.etag)

            record.body = data
            record.complete = True
            if sha256(data).hexdigest() != digest:
                record.verified = False
                raise OriginUnavailable('artifact checksum mismatch')
            record.verified = True
            return Reply(200, data)
        finally:
            conn.close()

    def _find_overlap(self, generation, path, size, digest, old_started, old_ended):
        key = ('verified', generation, path, size, digest)
        with self._lock:
            works = list(self._verified_history.get(key, ()))
        eligible = [w for w in works if w.accepted_at <= old_ended + 1e-9]
        if not eligible:
            return None

        def overlaps_old_get(work):
            start = work.started_at if work.started_at is not None else work.accepted_at
            if work.first is not None and work.first.ended_at:
                end = work.first.ended_at
            elif work.ended_at is not None:
                end = work.ended_at
            else:
                end = old_ended
            return start <= old_ended and end >= old_started

        overlapping = [w for w in eligible if overlaps_old_get(w)]
        candidates = overlapping or eligible
        candidates.sort(key=lambda w: w.accepted_at)
        return candidates[-1]

    def _continue_after_break(self, work, truncated):
        _, generation, path, size, digest = work.key
        old_origin = work.origin
        old_started = work.started_at if work.started_at is not None else monotonic()
        old_ended = monotonic()
        prefix = truncated.prefix
        etag = truncated.etag

        with self._lock:
            if self._closed:
                raise OriginUnavailable('coalescer is closed')
            target_generation = self._generation
            target_origin = self._origin

        # Continuation requires an actual move to another address.  The target
        # (origin and generation) is fixed here; later switches must not move it.
        if target_origin == old_origin:
            raise OriginUnavailable('no accepted backup origin after stream break')

        overlap = self._find_overlap(
            target_generation, path, size, digest, old_started, old_ended)
        prefix_etag_ok = bool(prefix) and _etag_matches_manifest(etag, digest)

        if overlap is not None and prefix_etag_ok:
            # The overlapping read may still be running its first GET (the spec
            # only requires it to have been accepted before the old GET ended)
            # or may already have ended.  Wait only for that first response; do
            # not attach to the overlap work's own later refetch.
            if not overlap.first_done.wait(FIRST_RESPONSE_WAIT):
                raise OriginUnavailable(
                    'overlapping same-manifest first response did not settle')
            first = overlap.first
            if first is None or not first.verified or first.body is None:
                # The shared first response failed (transport, status, length or
                # digest).  End the continuation; never follow its refetch.
                raise OriginUnavailable('overlapping same-manifest read failed')

            # Special stitch path: no full GET.  The single appended GET may
            # only request the exact missing suffix via a single Range.
            candidate = None
            range_error = None
            try:
                suffix = self._fetch_missing_suffix(
                    target_origin, path, size, len(prefix))
                stitched = prefix + suffix
                if (len(stitched) == size
                        and sha256(stitched).hexdigest() == digest):
                    candidate = stitched
            except OriginUnavailable as error:
                range_error = error

            if candidate is None:
                # The overlap's first full response already carries the complete
                # artifact (it may have ended): reuse its suffix without any
                # additional GET.  This still counts as the same continuation.
                overlap_body = first.body
                stitched = prefix + overlap_body[len(prefix):]
                if (len(overlap_body) == size
                        and len(stitched) == size
                        and sha256(stitched).hexdigest() == digest):
                    candidate = stitched
                else:
                    raise OriginUnavailable(
                        'continued artifact failed verification%s'
                        % (': %s' % range_error if range_error else ''))
            return Reply(200, candidate)

        # Other scenarios: one full re-fetch from the accepted backup origin.
        body = self._fetch_full_artifact(target_origin, path, size, digest)
        return Reply(200, body)

    def _fetch_missing_suffix(self, addr, path, size, prefix_len):
        if not (0 < prefix_len < size):
            raise OriginUnavailable('invalid prefix length for suffix range')
        conn = HTTPConnection(addr[0], addr[1], timeout=SOCKET_TIMEOUT)
        try:
            conn.request('GET', path,
                         headers={'Range': 'bytes=%d-' % prefix_len})
            response = conn.getresponse()
            try:
                if response.status != 206:
                    raise OriginUnavailable(
                        'suffix continuation expected 206, got %s'
                        % response.status)
                content_range = response.getheader('Content-Range') or ''
                match = fullmatch(
                    r'bytes[ \t]+(\d+)-(\d+)/(\d+|\*)',
                    content_range.strip())
                if match is None:
                    raise OriginUnavailable(
                        'missing or malformed Content-Range: %r' % content_range)
                start = int(match.group(1))
                end = int(match.group(2))
                total_text = match.group(3)
                total = None if total_text == '*' else int(total_text)
                if (start != prefix_len or end != size - 1
                        or (total is not None and total != size)):
                    raise OriginUnavailable(
                        'Content-Range interval does not match missing suffix')
                suffix = response.read(MAX_BODY + 1)
                if len(suffix) != size - prefix_len:
                    raise OriginUnavailable('range suffix body length mismatch')
                return suffix
            finally:
                response.close()
        except OriginUnavailable:
            raise
        except (OSError, HTTPException) as error:
            raise OriginUnavailable('suffix range read failed') from error
        finally:
            conn.close()

    def _fetch_full_artifact(self, addr, path, size, digest):
        conn = HTTPConnection(addr[0], addr[1], timeout=SOCKET_TIMEOUT)
        try:
            conn.request('GET', path)
            response = conn.getresponse()
            try:
                if response.status != 200:
                    raise OriginUnavailable(
                        'full continuation expected 200, got %s'
                        % response.status)
                body = response.read(MAX_BODY + 1)
            finally:
                response.close()
            if len(body) != size or sha256(body).hexdigest() != digest:
                raise OriginUnavailable(
                    'full continuation artifact failed verification')
            return body
        except OriginUnavailable:
            raise
        except (OSError, HTTPException) as error:
            raise OriginUnavailable('full continuation read failed') from error
        finally:
            conn.close()
