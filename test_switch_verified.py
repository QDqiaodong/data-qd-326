"""Tests for origin switching and manifest-pinned in-flight continuation."""
import hashlib
import socket
import threading
import time
import unittest
from concurrent.futures import TimeoutError as FuturesTimeout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from coalescer import (
    Busy,
    Coalescer,
    OriginUnavailable,
    Reply,
)

PREFIX_LEN = 137
ARTIFACT = bytes((i * 7 + 3) & 0xFF for i in range(1200))
SIZE = len(ARTIFACT)
SHA = hashlib.sha256(ARTIFACT).hexdigest()
ETAG = '"' + SHA + '"'
PREFIX = ARTIFACT[:PREFIX_LEN]
WRONG = b'Z' * SIZE

PROBE_BODY = b'probe-ready-content!'
PROBE_SIZE = len(PROBE_BODY)
PROBE_SHA = hashlib.sha256(PROBE_BODY).hexdigest()
EMPTY_SHA = hashlib.sha256(b'').hexdigest()

TILE_OLD = b'old-tile-body-0123456789'
TILE_NEW = b'new-tile-body-abcdefghij'
FILL_BODY = b'fill-slot-holder'
AFTER_BODY = b'after-continuation'


def wait_event(event, what):
    if not event.wait(10):
        raise AssertionError('timed out waiting for %s' % what)


class Rec:
    __slots__ = ('path', 'range')

    def __init__(self, handler):
        self.path = handler.path
        self.range = handler.headers.get('Range')


class FakeOrigin:
    """Scripted loopback origin with a request log and blocking events."""

    def __init__(self, name, asset_variant='correct', ready_failures=1):
        self.name = name
        self.asset_variant = asset_variant
        self.ready_failures = ready_failures
        self.requests = []
        self.log_lock = threading.Lock()
        self.ready_calls = 0

        self.old_tile_started = threading.Event()
        self.release_old_tile = threading.Event()
        self.new_tile_started = threading.Event()
        self.release_new_tile = threading.Event()
        self.asset_started = threading.Event()
        self.asset_prefix_sent = threading.Event()
        self.break_asset = threading.Event()
        self.fill_started = threading.Event()
        self.release_fill = threading.Event()
        self.ready_started = threading.Event()
        self.probe_hold = threading.Event()
        self.hold_probe = False

        origin = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.0'

            def log_message(self, *_args):
                pass

            def _record(self):
                rec = Rec(self)
                with origin.log_lock:
                    origin.requests.append(rec)
                return rec

            def _send(self, status, body, headers=None):
                self.send_response(status)
                self.send_header('Content-Length', str(len(body)))
                for key, value in (headers or {}).items():
                    self.send_header(key, value)
                self.end_headers()
                if body:
                    self.wfile.write(body)

            def do_GET(self):
                path = self.path.split('?', 1)[0]
                rec = self._record()
                try:
                    if path == '/ready':
                        origin.ready_calls += 1
                        origin.ready_started.set()
                        if origin.hold_probe:
                            origin.probe_hold.wait(10)
                        if origin.ready_calls <= origin.ready_failures:
                            self._send(500, b'ready not ready')
                        else:
                            self._send(200, PROBE_BODY,
                                       {'ETag': '"' + PROBE_SHA + '"'})
                        return

                    if path == '/tile':
                        if origin.name == 'old':
                            origin.old_tile_started.set()
                            if not origin.release_old_tile.wait(10):
                                raise RuntimeError('old tile release timeout')
                            self._send(200, TILE_OLD)
                        else:
                            origin.new_tile_started.set()
                            if not origin.release_new_tile.wait(10):
                                raise RuntimeError('new tile release timeout')
                            self._send(200, TILE_NEW)
                        return

                    if path == '/asset':
                        origin.asset_started.set()
                        if rec.range is not None:
                            assert rec.range == 'bytes=%d-' % PREFIX_LEN, rec.range
                            suffix = ARTIFACT[PREFIX_LEN:]
                            self._send(206, suffix, {
                                'ETag': ETAG,
                                'Content-Range': 'bytes %d-%d/%d' % (
                                    PREFIX_LEN, SIZE - 1, SIZE),
                            })
                            return
                        if origin.name == 'old':
                            self.send_response(200)
                            self.send_header('Content-Length', str(SIZE))
                            self.send_header('ETag', ETAG)
                            self.end_headers()
                            self.wfile.write(PREFIX)
                            self.wfile.flush()
                            origin.asset_prefix_sent.set()
                            if not origin.break_asset.wait(10):
                                raise RuntimeError('asset break timeout')
                            try:
                                self.connection.shutdown(socket.SHUT_RDWR)
                            except OSError:
                                pass
                            self.connection.close()
                            return
                        if origin.asset_variant == 'correct':
                            self._send(200, ARTIFACT, {'ETag': ETAG})
                        else:
                            self._send(200, WRONG, {'ETag': ETAG})
                        return

                    if path == '/fill':
                        origin.fill_started.set()
                        if not origin.release_fill.wait(10):
                            raise RuntimeError('fill release timeout')
                        self._send(200, FILL_BODY)
                        return

                    if path == '/after':
                        self._send(200, AFTER_BODY)
                        return

                    if path == '/empty':
                        self._send(200, b'')
                        return

                    self._send(404, b'not found')
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={'poll_interval': 0.01})
        self.thread.start()
        self.addr = self.server.server_address

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)

    def requests_for(self, path):
        with self.log_lock:
            return [r for r in self.requests
                    if r.path.split('?', 1)[0] == path]

    def count(self, path):
        return len(self.requests_for(path))

    def ranges_for(self, path):
        return [r for r in self.requests_for(path) if r.range is not None]

    def full_gets_for(self, path):
        return [r for r in self.requests_for(path) if r.range is None]


class ValidationTests(unittest.TestCase):
    def test_invalid_arguments_raise_value_error(self):
        live = FakeOrigin('val', ready_failures=0)
        client = Coalescer(live.addr, capacity=2)
        try:
            bad_paths = ['relative', '//x', '/a b', '/a\x00b',
                         '/a#frag', 123, None]
            for path in bad_paths:
                with self.assertRaises(ValueError):
                    client.join(path)
                with self.assertRaises(ValueError):
                    client.join_verified(path, 0, 'a' * 64)
                with self.assertRaises(ValueError):
                    client.switch_origin(live.addr, path, 0, 'a' * 64)

            bad_manifests = [
                (-1, SHA), (65537, SHA), (True, SHA), (False, SHA),
                (1.0, SHA), ('3', SHA), (None, SHA),
                (0, SHA.upper()), (0, 'g' * 64), (0, 'a' * 63),
                (0, 'a' * 65), (0, ''), (0, 123),
            ]
            for size, digest in bad_manifests:
                with self.assertRaises(ValueError):
                    client.join_verified('/x', size, digest)
                with self.assertRaises(ValueError):
                    client.switch_origin(
                        live.addr, '/ready', size, digest)

            bad_origins = [
                ('', 80), ('host', 0), ('host', 65536), ('host', True),
                ('host', False), ('host', 1.5), (123, 80), (None, 80),
                ('host', '80'), ('host',),
            ]
            for origin in bad_origins:
                with self.assertRaises(ValueError):
                    client.switch_origin(origin, '/ready', 0, EMPTY_SHA)

            self.assertEqual(
                client.join_verified('/empty', 0, EMPTY_SHA).read(5),
                Reply(200, b''))
            client.close()
        finally:
            client.close()
            live.close()

    def test_closed_coalescer_rejects_all_entries(self):
        live = FakeOrigin('val', ready_failures=0)
        client = Coalescer(live.addr)
        client.close()
        with self.assertRaises(RuntimeError):
            client.join('/x')
        with self.assertRaises(RuntimeError):
            client.join_verified('/x', 0, EMPTY_SHA)
        with self.assertRaises(RuntimeError):
            client.switch_origin(live.addr, '/ready', 0, EMPTY_SHA)
        live.close()


class SwitchGenerationTests(unittest.TestCase):
    def test_failed_probe_keeps_routing_and_successful_switch_generates(self):
        old = FakeOrigin('old')
        new = FakeOrigin('new')
        client = Coalescer(old.addr, capacity=2)
        try:
            self.assertFalse(client.switch_origin(
                new.addr, '/ready', PROBE_SIZE, PROBE_SHA))
            wait_event(new.ready_started, 'ready hit')
            self.assertEqual(new.count('/ready'), 1)
            self.assertEqual(client._generation, 0)
            self.assertEqual(client._origin, old.addr)

            # Content mismatch is also a non-switch.
            self.assertFalse(client.switch_origin(
                new.addr, '/ready', PROBE_SIZE, 'b' * 64))
            self.assertEqual(client._generation, 0)

            self.assertTrue(client.switch_origin(
                new.addr, '/ready', PROBE_SIZE, PROBE_SHA))
            self.assertEqual(client._generation, 1)
            self.assertEqual(client._origin, new.addr)
            self.assertEqual(new.count('/ready'), 3)
            client.close()
        finally:
            client.close()
            old.close()
            new.close()

    def test_probe_uses_slot_and_busy_at_capacity(self):
        old = FakeOrigin('old')
        new = FakeOrigin('new', ready_failures=0)
        client = Coalescer(old.addr, capacity=2)
        try:
            first = client.join('/tile')
            second = client.join('/fill')
            wait_event(old.old_tile_started, 'old tile')
            wait_event(old.fill_started, 'old fill')
            with self.assertRaises(Busy):
                client.switch_origin(
                    new.addr, '/ready', PROBE_SIZE, PROBE_SHA)
            # Existing keys remain joinable while slots are full.
            self.assertIsInstance(client.join('/tile'), type(first))
            old.release_fill.set()
            self.assertEqual(second.read(5), Reply(200, FILL_BODY))
            self.assertTrue(client.switch_origin(
                new.addr, '/ready', PROBE_SIZE, PROBE_SHA))
            old.release_old_tile.set()
            self.assertEqual(first.read(5), Reply(200, TILE_OLD))
            client.close()
        finally:
            old.release_old_tile.set()
            old.release_fill.set()
            client.close()
            old.close()
            new.close()

    def test_same_path_across_generations_does_not_coalesce(self):
        old = FakeOrigin('old')
        new = FakeOrigin('new', ready_failures=0)
        client = Coalescer(old.addr, capacity=3)
        try:
            old_tile = client.join('/tile')
            wait_event(old.old_tile_started, 'old tile')
            self.assertTrue(client.switch_origin(
                new.addr, '/ready', PROBE_SIZE, PROBE_SHA))
            new_tile = client.join('/tile')
            wait_event(new.new_tile_started, 'new tile')
            self.assertEqual(old.count('/tile'), 1)
            self.assertEqual(new.count('/tile'), 1)
            old.release_old_tile.set()
            new.release_new_tile.set()
            self.assertEqual(old_tile.read(5), Reply(200, TILE_OLD))
            self.assertEqual(new_tile.read(5), Reply(200, TILE_NEW))
            client.close()
        finally:
            old.release_old_tile.set()
            new.release_new_tile.set()
            client.close()
            old.close()
            new.close()

    def test_close_during_probe_returns_false(self):
        held = FakeOrigin('held', ready_failures=0)
        held.hold_probe = True
        client = Coalescer(('127.0.0.1', 1), capacity=2)
        outcome = {}

        def switch():
            outcome['value'] = client.switch_origin(
                held.addr, '/ready', PROBE_SIZE, PROBE_SHA)

        thread = threading.Thread(target=switch)
        thread.start()
        wait_event(held.ready_started, 'held probe')
        time.sleep(0.1)
        releaser = threading.Thread(
            target=lambda: (time.sleep(0.3), held.probe_hold.set()))
        releaser.start()
        client.close()
        releaser.join(5)
        thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertIs(outcome.get('value'), False)
        self.assertEqual(client._generation, 0)
        held.close()


class VerifiedReadTests(unittest.TestCase):
    def test_coalescing_keys_and_fresh_read_after_completion(self):
        origin = FakeOrigin('new', ready_failures=0)
        client = Coalescer(origin.addr, capacity=4)
        try:
            digest = hashlib.sha256(b'abc').hexdigest()
            first = client.join_verified('/empty', 0, EMPTY_SHA)
            second = client.join_verified('/empty', 0, EMPTY_SHA)
            self.assertEqual(first.read(5), Reply(200, b''))
            self.assertEqual(second.read(5), Reply(200, b''))

            bad_digest = hashlib.sha256(b'abd').hexdigest()
            with self.assertRaises(OriginUnavailable):
                client.join_verified('/empty', 0, bad_digest).read(5)
            # A completed read is not cached: a new GET is issued.
            self.assertEqual(
                client.join_verified('/empty', 0, EMPTY_SHA).read(5),
                Reply(200, b''))
            self.assertEqual(origin.count('/empty'), 3)
            client.close()
        finally:
            client.close()
            origin.close()

    def test_break_without_switch_fails_and_releases_slot(self):
        old = FakeOrigin('old')
        client = Coalescer(old.addr, capacity=2)
        try:
            obs = client.join_verified('/asset', SIZE, SHA)
            wait_event(old.asset_prefix_sent, 'prefix')
            old.break_asset.set()
            with self.assertRaises(OriginUnavailable):
                obs.read(10)
            self.assertEqual(
                client.join_verified('/empty', 0, EMPTY_SHA).read(5),
                Reply(200, b''))
            client.close()
        finally:
            old.break_asset.set()
            client.close()
            old.close()

    def test_break_after_switch_without_overlap_uses_full_refetch(self):
        old = FakeOrigin('old')
        new = FakeOrigin('new', asset_variant='correct', ready_failures=0)
        client = Coalescer(old.addr, capacity=2)
        try:
            obs = client.join_verified('/asset', SIZE, SHA)
            wait_event(old.asset_prefix_sent, 'prefix')
            self.assertTrue(client.switch_origin(
                new.addr, '/ready', PROBE_SIZE, PROBE_SHA))
            old.break_asset.set()
            self.assertEqual(obs.read(10), Reply(200, ARTIFACT))
            self.assertEqual(new.count('/asset'), 1)
            self.assertEqual(new.ranges_for('/asset'), [])
            self.assertEqual(old.count('/asset'), 1)
            client.close()
        finally:
            old.break_asset.set()
            client.close()
            old.close()
            new.close()


class MegaScenarioTests(unittest.TestCase):
    def _run(self, variant):
        old = FakeOrigin('old')
        new = FakeOrigin('new', asset_variant=variant)
        client = Coalescer(old.addr, capacity=4)
        try:
            self.assertFalse(client.switch_origin(
                new.addr, '/ready', PROBE_SIZE, PROBE_SHA))
            wait_event(new.ready_started, 'ready first hit')
            self.assertEqual(client._origin, old.addr)

            old_tile = client.join('/tile')
            wait_event(old.old_tile_started, 'old tile')
            with self.assertRaises(FuturesTimeout):
                old_tile.read(timeout=0)

            old_asset_1 = client.join_verified('/asset', SIZE, SHA)
            old_asset_2 = client.join_verified('/asset', SIZE, SHA)
            wait_event(old.asset_prefix_sent, 'old asset prefix')
            time.sleep(0.05)
            self.assertEqual(old.count('/asset'), 1)

            self.assertTrue(client.switch_origin(
                new.addr, '/ready', PROBE_SIZE, PROBE_SHA))
            self.assertEqual(client._generation, 1)

            new_tile = client.join('/tile')
            wait_event(new.new_tile_started, 'new tile')

            new_asset = client.join_verified('/asset', SIZE, SHA)
            if variant == 'correct':
                self.assertEqual(new_asset.read(10), Reply(200, ARTIFACT))
            else:
                with self.assertRaises(OriginUnavailable):
                    new_asset.read(10)
            self.assertEqual(len(new.full_gets_for('/asset')), 1)

            fill = client.join('/fill')
            wait_event(new.fill_started, 'fill')
            with client._lock:
                self.assertEqual(len(client._pending), 4)

            old.break_asset.set()

            if variant == 'correct':
                self.assertEqual(old_asset_1.read(10),
                                 Reply(200, ARTIFACT))
                self.assertEqual(old_asset_2.read(10),
                                 Reply(200, ARTIFACT))
            else:
                with self.assertRaises(OriginUnavailable):
                    old_asset_1.read(10)
                with self.assertRaises(OriginUnavailable):
                    old_asset_2.read(10)

            ranges = new.ranges_for('/asset')
            if variant == 'correct':
                self.assertEqual(len(ranges), 1)
                self.assertEqual(ranges[0].range,
                                 'bytes=%d-' % PREFIX_LEN)
                self.assertEqual(new.count('/asset'), 2)
            else:
                self.assertEqual(ranges, [])
                self.assertEqual(new.count('/asset'), 1)
            self.assertEqual(len(old.requests_for('/asset')), 1)

            after = client.join('/after')
            self.assertEqual(after.read(10), Reply(200, AFTER_BODY))

            old.release_old_tile.set()
            new.release_new_tile.set()
            new.release_fill.set()
            self.assertEqual(old_tile.read(10), Reply(200, TILE_OLD))
            self.assertEqual(new_tile.read(10), Reply(200, TILE_NEW))
            self.assertEqual(fill.read(10), Reply(200, FILL_BODY))

            re_read = client.join('/tile').read(10)
            self.assertEqual(re_read, Reply(200, TILE_NEW))
            self.assertEqual(old.count('/tile'), 1)
            self.assertEqual(new.count('/tile'), 2)
            client.close()
        finally:
            old.release_old_tile.set()
            old.break_asset.set()
            new.release_new_tile.set()
            new.release_fill.set()
            client.close()
            old.close()
            new.close()

    def test_correct_artifact_continues_with_precise_suffix_range(self):
        self._run('correct')

    def test_mismatched_new_artifact_fails_both_observers(self):
        self._run('wrong')


if __name__ == '__main__':
    unittest.main(verbosity=2)
