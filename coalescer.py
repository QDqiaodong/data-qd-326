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

``OriginSlots`` shares a fixed number of origin-work slots between independent
gateway processes through a caller-provided directory.  Slots are process-held
POSIX record locks: the kernel drops a dead process's slots immediately, and a
forked child does not inherit them.
"""
from __future__ import annotations

import errno
import fcntl
import os
import stat
import tempfile
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
from re import fullmatch
from threading import Event, Lock, RLock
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
                 'ended_at', 'first', 'first_done', 'lease')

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
        # Group slot held for the entire life of this work, including any
        # verified continuation GETs.
        self.lease = None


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


# ---------------------------------------------------------------- origin slots
#
# Shared slots are POSIX record locks (``fcntl.lockf``) held on per-slot files.
# Record locks are owned by the process, not by the descriptor: the kernel
# releases them when that process exits (including SIGKILL), and a forked child
# inherits the descriptor but not the lock.  That is exactly the lifecycle the
# gateway needs, and it is why ``flock`` is unsuitable (a flock reference
# survives the forking process in the child).
#
# Within a single process record locks do not conflict with each other, so a
# module-level map serialises acquisitions between independent instances of
# this component in the same process.  It is keyed by the canonical slot file
# path, which also lets us decide a slot is taken before opening it -- opening
# and closing a *second* descriptor to a file would drop this process's lock on
# that file.

_SLOT_LIMIT_FILE = 'origin-slots.limit'
_SLOT_FILE = 'origin-slots-%d.slot'
_SLOT_LIMIT_MAX = 64

_slot_lock = Lock()
_held_slots = {}  # canonical slot file path -> descriptor holding the lock


def _slots_before_fork():
    _slot_lock.acquire()


def _slots_after_fork_parent():
    _slot_lock.release()


def _slots_after_fork_child():
    """A child owns no record locks, so start from an empty in-process view."""
    global _slot_lock
    _held_slots.clear()
    _slot_lock = Lock()


if hasattr(os, 'register_at_fork'):
    # Hold the map lock across the fork so another thread cannot mutate the
    # map mid-fork; the child then starts with a fresh, empty view.  These
    # functions resolve ``_slot_lock`` by name so they track a lock that a
    # previous fork replaced in this process.
    os.register_at_fork(
        before=_slots_before_fork,
        after_in_parent=_slots_after_fork_parent,
        after_in_child=_slots_after_fork_child)


def _validate_slot_limit(limit):
    if type(limit) is not int or not 1 <= limit <= _SLOT_LIMIT_MAX:
        raise ValueError('slot limit must be an integer in [1, 64]')


def _validate_slot_directory(directory):
    try:
        raw = os.fspath(directory)
    except TypeError as error:
        raise ValueError(
            'directory must be an existing local directory') from error
    if not isinstance(raw, (str, bytes)):
        raise ValueError('directory must be an existing local directory')
    path = os.path.realpath(os.fsdecode(raw))
    try:
        info = os.stat(path)
    except OSError as error:
        raise ValueError(
            'directory must be an existing local directory') from error
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError('directory must be an existing local directory')
    return path


def _read_slot_limit(path):
    with open(path, 'rb') as stream:
        raw = stream.read(_SLOT_LIMIT_MAX + 1)
    try:
        text = raw.decode('ascii')
    except UnicodeDecodeError as error:
        raise ValueError('invalid slot limit file') from error
    text = text.strip()
    # Only ASCII digits survive the decode; reject signs, spaces and the empty
    # string before interpreting the value.
    if not text or not text.isdigit():
        raise ValueError('invalid slot limit file')
    value = int(text)
    if not 1 <= value <= _SLOT_LIMIT_MAX:
        raise ValueError('invalid slot limit file')
    return value


def _establish_slot_limit(directory, limit):
    """Return the group limit, creating it on first use.

    The limit file is published with a fully written temporary file linked into
    place, so a concurrent first opener always observes a complete value rather
    than a partial write.
    """
    path = os.path.join(directory, _SLOT_LIMIT_FILE)
    try:
        established = _read_slot_limit(path)
    except FileNotFoundError:
        established = None
    if established is None:
        fd, temporary = tempfile.mkstemp(
            prefix='.origin-slots-', dir=directory)
        try:
            with os.fdopen(fd, 'wb') as stream:
                stream.write(b'%d\n' % limit)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(temporary, path)
            except FileExistsError:
                pass
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
        established = _read_slot_limit(path)
    if established != limit:
        raise ValueError(
            'slot limit %d conflicts with established limit %d'
            % (limit, established))
    return established


class _SlotLease:
    """One occupied group slot, released exactly once."""

    __slots__ = ('_path', '_fd')

    def __init__(self, path, fd):
        self._path = path
        self._fd = fd

    def release(self):
        with _slot_lock:
            fd = self._fd
            if fd is None:
                return
            self._fd = None
            if _held_slots.get(self._path) == fd:
                del _held_slots[self._path]
            try:
                fcntl.lockf(fd, fcntl.LOCK_UN, 0, 0, os.SEEK_SET)
            finally:
                os.close(fd)


class OriginSlots:
    """A fixed pool of origin-work slots shared through a local directory.

    The directory identifies the group.  The first construction establishes the
    limit; later constructions (in any process) must use the same value.
    """

    def __init__(self, directory, limit):
        _validate_slot_limit(limit)
        self._directory = _validate_slot_directory(directory)
        self._limit = _establish_slot_limit(self._directory, limit)
        self._paths = [
            os.path.join(self._directory, _SLOT_FILE % index)
            for index in range(limit)
        ]

    @property
    def limit(self):
        return self._limit

    def _try_acquire(self):
        """Return a lease on a free slot, or ``None`` when the group is full."""
        with _slot_lock:
            for path in self._paths:
                if path in _held_slots:
                    # Occupied by another in-process instance.
                    continue
                fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
                try:
                    fcntl.lockf(
                        fd, fcntl.LOCK_EX | fcntl.LOCK_NB,
                        0, 0, os.SEEK_SET)
                except OSError as error:
                    os.close(fd)
                    if error.errno in (errno.EACCES, errno.EAGAIN):
                        # Held by another process.
                        continue
                    raise
                _held_slots[path] = fd
                return _SlotLease(path, fd)
            return None


class Coalescer:
    def __init__(self, origin, *, capacity=4, slots=None):
        if type(capacity) is not int or capacity < 1:
            raise ValueError('capacity must be positive')
        if slots is not None and not isinstance(slots, OriginSlots):
            raise ValueError('slots must be an OriginSlots instance')
        self._origin = origin
        self._capacity = capacity
        self._slots = slots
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
            lease = self._acquire_group_slot()
            result = Future()
            work = _Work(key, result, self._origin)
            work.lease = lease
            self._pending[key] = work
            try:
                self._pool.submit(self._deliver_normal, work)
            except BaseException:
                self._pending.pop(key, None)
                self._release_lease(lease)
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
            lease = self._acquire_group_slot()
            result = Future()
            work = _Work(key, result, self._origin)
            work.lease = lease
            self._pending[key] = work
            self._verified_history.setdefault(key, []).append(work)
            try:
                self._pool.submit(self._deliver_verified, work)
            except BaseException:
                self._pending.pop(key, None)
                self._release_lease(lease)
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
            lease = self._acquire_group_slot()
            self._probe_seq += 1
            key = ('probe', self._probe_seq)
            result = Future()
            work = _Work(key, result, addr)
            work.lease = lease
            self._pending[key] = work
            try:
                self._pool.submit(
                    self._run_probe, work, addr, probe_path,
                    probe_size, probe_sha256)
            except BaseException:
                self._pending.pop(key, None)
                self._release_lease(lease)
                raise
        return result.result()

    def _acquire_group_slot(self):
        """Reserve one shared group slot or raise ``Busy`` immediately."""
        if self._slots is None:
            return None
        lease = self._slots._try_acquire()
        if lease is None:
            raise Busy('all shared origin slots are occupied')
        return lease

    @staticmethod
    def _release_lease(lease):
        if lease is not None:
            lease.release()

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
            lease = work.lease
            work.lease = None
        # Release before publishing the result: by the time an observer can
        # read the outcome, the slot is already available to new work.
        if lease is not None:
            lease.release()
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
            lease = work.lease
            work.lease = None
            if matched and not self._closed:
                self._generation += 1
                self._origin = addr
                self._generations[self._generation] = addr
                outcome = True
            else:
                # Failed content, failed transport, or close() won the race
                # before the generation flip: keep the existing routing.
                outcome = False
        # Return the probe's slot before its verdict becomes readable, so a
        # caller that has the result already finds the slot free again.
        if lease is not None:
            lease.release()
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
