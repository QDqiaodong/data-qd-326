"""Tests for ``Coalescer.join_variant``: negotiated dispatch and caching.

The centerpiece ``CardChoreographyTests`` mirrors the acceptance scenario:
a two-slot local origin whose ``/card`` varies only by language, a held
English body, an independent French fetch, class coalescing onto the English
GET, a truncated English failure, cache reuse, clock-driven revalidation with
``If-None-Match``, a mismatched 304 and a ``no-store`` eviction.
"""
import hashlib
import socket
import threading
import time
import unittest
from concurrent.futures import TimeoutError as FuturesTimeout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from tempfile import TemporaryDirectory

from coalescer import (
    Busy,
    Coalescer,
    OriginSlots,
    OriginUnavailable,
    Reply,
)

EN_BODY = b'English card body: complete and cached'
FR_BODY = b'French card body: premiere version'
FR_BODY_V2 = b'French card body: no-store nouvelle version'
FR_BODY_V3 = b'French card body: rerefetch sans validateur'
EN_ETAG = '"en-card-etag"'
FR_ETAG = '"fr-card-etag"'
FR_ETAG_V2 = '"fr-card-etag-v2"'
FR_ETAG_V3 = '"fr-card-etag-v3"'
EN_MAX_AGE = 5
FR_MAX_AGE = 60
PROBE_BODY = b'variant switch probe body'
PROBE_SHA = hashlib.sha256(PROBE_BODY).hexdigest()


class RequestRecord:
    __slots__ = ('method', 'path', 'lang', 'client', 'inm')

    def __init__(self, method, path, headers):
        self.method = method
        self.path = path
        self.lang = headers.get('Accept-Language')
        self.client = headers.get('X-Client-Class')
        self.inm = headers.get('If-None-Match')


class _Server:
    """Threading loopback server with a request log and condition."""

    def __init__(self, handler_cls):
        self.requests = []
        self.lock = threading.Lock()
        self.cond = threading.Condition(self.lock)
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), handler_cls)
        self.server.daemon_threads = True
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={'poll_interval': 0.01}, daemon=True)
        self.thread.start()
        self.addr = self.server.server_address

    def record(self, method, path, headers):
        rec = RequestRecord(method, path, headers)
        with self.cond:
            self.requests.append(rec)
            self.cond.notify_all()
        return rec

    def count(self, method=None, path=None, lang=None):
        with self.lock:
            return sum(
                1 for r in self.requests
                if (method is None or r.method == method)
                and (path is None or r.path.split('?', 1)[0] == path)
                and (lang is None or r.lang == lang))

    def records(self, **filters):
        with self.lock:
            out = list(self.requests)
        for key, value in filters.items():
            if key == 'method':
                out = [r for r in out if r.method == value]
            elif key == 'path':
                out = [r for r in out if r.path.split('?', 1)[0] == value]
            elif key == 'lang':
                out = [r for r in out if r.lang == value]
        return out

    def wait_count(self, predicate, timeout=10):
        deadline = time.monotonic() + timeout
        with self.cond:
            while not predicate():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self.cond.wait(remaining)
        return predicate()

    def close(self, gates=()):
        for gate in gates:
            try:
                gate.set()
            except Exception:
                pass
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)


def _handler_class(origin, dispatch):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, *_args):
            pass

        def do_HEAD(self):
            origin.record('HEAD', self.path, self.headers)
            dispatch(self, 'HEAD')

        def do_GET(self):
            origin.record('GET', self.path, self.headers)
            dispatch(self, 'GET')

    return Handler


def _send(handler, status, body=b'', headers=None):
    handler.send_response(status)
    handler.send_header('Content-Length', str(len(body)))
    for key, value in (headers or {}).items():
        handler.send_header(key, value)
    handler.end_headers()
    if body:
        handler.wfile.write(body)


class CardOrigin(_Server):
    """The acceptance origin: /card varies only on Accept-Language."""

    def __init__(self):
        self.vary = 'Accept-Language'
        self.en_headers_sent = threading.Event()
        self.en_release = threading.Event()
        self.en_break = False
        self.hold_en_304 = False
        self.en_cond_started = threading.Event()
        self.en_cond_release = threading.Event()
        self.fr_bad_304 = False
        self.fr_no_store = False
        super().__init__(_handler_class(self, self._dispatch))

    def _dispatch(self, handler, method):
        path = handler.path.split('?', 1)[0]
        try:
            if path != '/card':
                _send(handler, 404, b'not found')
                return
            if method == 'HEAD':
                handler.send_response(200)
                handler.send_header('Vary', self.vary)
                handler.send_header('Content-Length', '0')
                handler.end_headers()
                return

            lang = handler.headers.get('Accept-Language')
            if lang == 'en':
                self._dispatch_en(handler)
            elif lang == 'fr':
                self._dispatch_fr(handler)
            else:
                _send(handler, 400, b'bad language')
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    def _dispatch_en(self, handler):
        en_n = self.count('GET', '/card', 'en')
        inm = handler.headers.get('If-None-Match')
        if en_n == 1:
            # First English GET: headers go out, then the body is suspended.
            handler.send_response(200)
            handler.send_header('Content-Length', str(len(EN_BODY)))
            handler.send_header('Vary', self.vary)
            handler.send_header('ETag', EN_ETAG)
            handler.send_header('Cache-Control', 'max-age=%d' % EN_MAX_AGE)
            handler.end_headers()
            self.en_headers_sent.set()
            if not self.en_release.wait(30):
                raise RuntimeError('en release timeout')
            if self.en_break:
                try:
                    handler.wfile.write(EN_BODY[:13])
                    handler.wfile.flush()
                    handler.connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                handler.close_connection = True
            else:
                handler.wfile.write(EN_BODY)
            return

        if inm == EN_ETAG:
            if self.hold_en_304:
                self.en_cond_started.set()
                if not self.en_cond_release.wait(30):
                    raise RuntimeError('en 304 release timeout')
            handler.send_response(304)
            handler.send_header('ETag', EN_ETAG)
            handler.send_header('Cache-Control', 'max-age=%d' % EN_MAX_AGE)
            handler.send_header('Vary', self.vary)
            handler.send_header('Content-Length', '0')
            handler.end_headers()
            return

        _send(handler, 200, EN_BODY, {
            'Vary': self.vary,
            'ETag': EN_ETAG,
            'Cache-Control': 'max-age=%d' % EN_MAX_AGE,
        })

    def _dispatch_fr(self, handler):
        fr_n = self.count('GET', '/card', 'fr')
        inm = handler.headers.get('If-None-Match')
        if fr_n == 1:
            _send(handler, 200, FR_BODY, {
                'Vary': self.vary,
                'ETag': FR_ETAG,
                'Cache-Control': 'max-age=%d' % FR_MAX_AGE,
            })
        elif inm == FR_ETAG and self.fr_bad_304:
            # Misbehaving revalidation: a 304 carrying the ENGLISH validator.
            handler.send_response(304)
            handler.send_header('ETag', EN_ETAG)
            handler.send_header('Cache-Control', 'max-age=%d' % EN_MAX_AGE)
            handler.send_header('Content-Length', '0')
            handler.end_headers()
        elif inm == FR_ETAG and self.fr_no_store:
            _send(handler, 200, FR_BODY_V2, {
                'Vary': self.vary,
                'ETag': FR_ETAG_V2,
                'Cache-Control': 'no-store',
            })
        else:
            # Post-no-store plain refetch: no validator must be attached.
            _send(handler, 200, FR_BODY_V3, {
                'Vary': self.vary,
                'ETag': FR_ETAG_V3,
                'Cache-Control': 'max-age=%d' % FR_MAX_AGE,
            })

    def close(self):
        super().close(gates=(self.en_release, self.en_cond_release))


class CardChoreographyTests(unittest.TestCase):
    def test_acceptance_scenario(self):
        origin = CardOrigin()
        now = [1000.0]
        client = Coalescer(
            origin.addr, capacity=2, variant_clock=lambda: now[0])
        try:
            # Cold en/web: one HEAD then the English GET whose body is held.
            en_web = client.join_variant('/card', 'en', 'web')
            self.assertTrue(origin.en_headers_sent.wait(10))
            self.assertEqual(origin.count('HEAD', '/card'), 1)
            self.assertEqual(origin.count('GET', '/card', 'en'), 1)

            # fr/web is a different representation and is served promptly.
            fr_web = client.join_variant('/card', 'fr', 'web')
            self.assertEqual(fr_web.read(10), Reply(200, FR_BODY))
            self.assertEqual(origin.count('GET', '/card', 'fr'), 1)

            # en/app selects the same English representation (Vary has no
            # X-Client-Class) and joins the in-flight English GET.
            en_app = client.join_variant('/card', 'en', 'app')
            self.assertEqual(origin.count('GET', '/card', 'en'), 1)

            # Make the held English body incomplete: both English observers
            # fail as OriginUnavailable; French remains readable and cached.
            origin.en_break = True
            origin.en_release.set()
            with self.assertRaises(OriginUnavailable):
                en_web.read(10)
            with self.assertRaises(OriginUnavailable):
                en_app.read(10)
            self.assertEqual(fr_web.read(2), Reply(200, FR_BODY))
            self.assertEqual(
                client.join_variant('/card', 'fr', 'web').read(5),
                Reply(200, FR_BODY))
            self.assertEqual(origin.count('GET', '/card', 'fr'), 1)

            # Complete English refetch; while fresh, reads hit the cache.
            en_complete = client.join_variant('/card', 'en', 'web')
            self.assertEqual(en_complete.read(10), Reply(200, EN_BODY))
            self.assertEqual(origin.count('GET', '/card', 'en'), 2)
            self.assertEqual(
                client.join_variant('/card', 'en', 'app').read(5),
                Reply(200, EN_BODY))
            self.assertEqual(origin.count('GET', '/card', 'en'), 2)

            # Advance only the English clock to expiry; both English classes
            # share a single conditional GET carrying the English ETag.
            now[0] += EN_MAX_AGE
            origin.hold_en_304 = True
            en_reval_web = client.join_variant('/card', 'en', 'web')
            en_reval_app = client.join_variant('/card', 'en', 'app')
            self.assertTrue(origin.en_cond_started.wait(10))
            self.assertEqual(origin.count('GET', '/card', 'en'), 3)
            en_cond = origin.records(method='GET', path='/card', lang='en')
            conditional = [r for r in en_cond if r.inm is not None]
            self.assertEqual(len(conditional), 1)
            self.assertEqual(conditional[0].inm, EN_ETAG)

            # While the English 304 is suspended, fresh French is read from
            # its own cache with no new origin request.
            fr_fresh = client.join_variant('/card', 'fr', 'web')
            self.assertEqual(fr_fresh.read(5), Reply(200, FR_BODY))
            self.assertEqual(origin.count('GET', '/card', 'fr'), 1)

            # Release: valid matching 304 renews English and delivers its
            # own old body to both shared observers.
            origin.en_cond_release.set()
            self.assertEqual(en_reval_web.read(10), Reply(200, EN_BODY))
            self.assertEqual(en_reval_app.read(10), Reply(200, EN_BODY))

            # Let French expire; the origin returns a 304 with the ENGLISH
            # ETag, which must not deliver the cached French body.
            now[0] += FR_MAX_AGE
            origin.fr_bad_304 = True
            fr_reval = client.join_variant('/card', 'fr', 'web')
            with self.assertRaises(OriginUnavailable):
                fr_reval.read(10)
            fr_cond = [
                r for r in origin.records(
                    method='GET', path='/card', lang='fr') if r.inm]
            self.assertEqual(len(fr_cond), 1)
            self.assertEqual(fr_cond[0].inm, FR_ETAG)

            # French obtains a no-store new body; the immediately following
            # read refetches and carries no old validator.
            origin.fr_bad_304 = False
            origin.fr_no_store = True
            fr_new = client.join_variant('/card', 'fr', 'web')
            self.assertEqual(fr_new.read(10), Reply(200, FR_BODY_V2))
            fr_next = client.join_variant('/card', 'fr', 'web')
            self.assertEqual(fr_next.read(10), Reply(200, FR_BODY_V3))
            fr_gets = origin.records(method='GET', path='/card', lang='fr')
            self.assertEqual(len(fr_gets), 4)
            self.assertEqual(fr_gets[2].inm, FR_ETAG)  # no-store GET revalidated
            self.assertIsNone(fr_gets[-1].inm)        # next read is plain
            client.close()
        finally:
            origin.en_release.set()
            origin.en_cond_release.set()
            client.close()
            origin.close()


class SimpleVariantOrigin(_Server):
    """Immediate variant origin whose Vary set and bodies are configurable."""

    def __init__(self, vary='Accept-Language', prefix='o',
                 head_failures=0, first_get_304=False):
        self.vary = vary
        self.prefix = prefix
        self.head_failures = head_failures
        self.head_calls = 0
        self.first_get_304 = first_get_304
        self.get_calls = 0
        self._state_lock = threading.Lock()
        super().__init__(_handler_class(self, self._dispatch))

    def _dispatch(self, handler, method):
        path = handler.path.split('?', 1)[0]
        try:
            if path == '/probe':
                _send(handler, 200, PROBE_BODY)
                return
            if method == 'HEAD':
                with self._state_lock:
                    self.head_calls += 1
                    call = self.head_calls
                if call <= self.head_failures:
                    _send(handler, 500, b'head broken')
                    return
                handler.send_response(200)
                if self.vary is not None:
                    handler.send_header('Vary', self.vary)
                handler.send_header('Content-Length', '0')
                handler.end_headers()
                return

            with self._state_lock:
                self.get_calls += 1
                get_call = self.get_calls
            lang = handler.headers.get('Accept-Language') or '-'
            client_class = handler.headers.get('X-Client-Class') or '-'
            if self.first_get_304 and get_call == 1:
                handler.send_response(304)
                handler.send_header('ETag', '"unexpected-first-304"')
                handler.send_header('Cache-Control', 'max-age=10')
                handler.send_header('Content-Length', '0')
                handler.end_headers()
                return
            body = '%s|%s|%s|%s' % (self.prefix, path, lang, client_class)
            etag = '"%s-%s-%s-%s"' % (self.prefix, path, lang, client_class)
            headers = {'ETag': etag, 'Cache-Control': 'max-age=60'}
            if self.vary is not None:
                headers['Vary'] = self.vary
            _send(handler, 200, body.encode('ascii'), headers)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    def head_count(self, path):
        return self.count('HEAD', path)


class VariantValidationTests(unittest.TestCase):
    def test_invalid_arguments_raise_value_error(self):
        client = Coalescer(('127.0.0.1', 1), capacity=2)
        try:
            bad_languages = [
                None, '', 'EN', 'English', 'en-US', 'fr ', 1, True, False,
                b'en', ['en'],
            ]
            for language in bad_languages:
                with self.assertRaises(ValueError):
                    client.join_variant('/card', language, 'web')
            bad_classes = [
                None, '', 'WEB', 'Web', 'mobile', 'app ', 0, True, False,
                b'web', ('web',),
            ]
            for client_class in bad_classes:
                with self.assertRaises(ValueError):
                    client.join_variant('/card', 'en', client_class)
            bad_paths = [
                'relative', '//x', '/a b', '/a\x00b', '/a#frag', 123, None,
            ]
            for path in bad_paths:
                with self.assertRaises(ValueError):
                    client.join_variant(path, 'en', 'web')
            with self.assertRaises(ValueError):
                Coalescer(('127.0.0.1', 1), variant_clock=123)
        finally:
            client.close()

    def test_closed_coalescer_rejects_variant_entry(self):
        origin = SimpleVariantOrigin()
        client = Coalescer(origin.addr)
        client.close()
        with self.assertRaises(RuntimeError):
            client.join_variant('/card', 'en', 'web')
        origin.close()


class VaryGroupingTests(unittest.TestCase):
    def _join_all(self, client, path='/card'):
        combos = [
            ('en', 'web'), ('en', 'app'),
            ('fr', 'web'), ('fr', 'app'),
        ]
        return {
            combo: client.join_variant(path, *combo)
            for combo in combos
        }

    def test_empty_vary_shares_everything(self):
        origin = SimpleVariantOrigin(vary=None)
        client = Coalescer(origin.addr, capacity=4)
        try:
            obs = self._join_all(client)
            replies = {
                combo: obs[combo].read(10) for combo in obs
            }
            expected = Reply(200, b'o|/card|en|web')
            for reply in replies.values():
                self.assertEqual(reply, expected)
            self.assertEqual(origin.count('HEAD', '/card'), 1)
            self.assertEqual(origin.count('GET', '/card'), 1)
            # Fresh cache serves all conditions without new requests.
            for combo in obs:
                self.assertEqual(
                    client.join_variant('/card', *combo).read(5), expected)
            self.assertEqual(origin.count('GET', '/card'), 1)
        finally:
            client.close()
            origin.close()

    def test_language_only_groups_by_language(self):
        origin = SimpleVariantOrigin(vary='Accept-Language')
        client = Coalescer(origin.addr, capacity=4)
        try:
            obs = self._join_all(client)
            self.assertEqual(obs[('en', 'web')].read(10).body,
                             b'o|/card|en|web')
            self.assertEqual(obs[('en', 'app')].read(10).body,
                             b'o|/card|en|web')  # starter headers win
            self.assertEqual(obs[('fr', 'web')].read(10).body,
                             b'o|/card|fr|web')
            self.assertEqual(obs[('fr', 'app')].read(10).body,
                             b'o|/card|fr|web')
            self.assertEqual(origin.count('HEAD', '/card'), 1)
            self.assertEqual(origin.count('GET', '/card', 'en'), 1)
            self.assertEqual(origin.count('GET', '/card', 'fr'), 1)
            # Cached reads add no requests.
            for combo in obs:
                client.join_variant('/card', *combo).read(5)
            self.assertEqual(origin.count('GET', '/card'), 2)
        finally:
            client.close()
            origin.close()

    def test_client_class_only_groups_by_class(self):
        origin = SimpleVariantOrigin(vary='X-Client-Class')
        client = Coalescer(origin.addr, capacity=4)
        try:
            obs = self._join_all(client)
            self.assertEqual(obs[('en', 'web')].read(10).body,
                             b'o|/card|en|web')
            self.assertEqual(obs[('fr', 'web')].read(10).body,
                             b'o|/card|en|web')  # same class selector
            self.assertEqual(obs[('en', 'app')].read(10).body,
                             b'o|/card|en|app')
            self.assertEqual(obs[('fr', 'app')].read(10).body,
                             b'o|/card|en|app')
            self.assertEqual(origin.count('GET', '/card'), 2)
            web_gets = [r for r in origin.records(
                method='GET', path='/card') if r.client == 'web']
            app_gets = [r for r in origin.records(
                method='GET', path='/card') if r.client == 'app']
            self.assertEqual(len(web_gets), 1)
            self.assertEqual(len(app_gets), 1)
        finally:
            client.close()
            origin.close()

    def test_both_vary_headers_make_four_representations(self):
        origin = SimpleVariantOrigin(
            vary='Accept-Language, X-Client-Class')
        client = Coalescer(origin.addr, capacity=4)
        try:
            obs = self._join_all(client)
            for (language, client_class), observation in obs.items():
                self.assertEqual(
                    observation.read(10).body,
                    ('o|/card|%s|%s' % (language, client_class)).encode())
            self.assertEqual(origin.count('HEAD', '/card'), 1)
            self.assertEqual(origin.count('GET', '/card'), 4)
        finally:
            client.close()
            origin.close()

    def test_vary_parsing_is_case_and_whitespace_insensitive(self):
        origin = SimpleVariantOrigin(
            vary='  accept-language ,  x-client-class ')
        client = Coalescer(origin.addr, capacity=4)
        try:
            self.assertEqual(
                client.join_variant('/card', 'en', 'web').read(10).body,
                b'o|/card|en|web')
            self.assertEqual(
                client.join_variant('/card', 'en', 'app').read(10).body,
                b'o|/card|en|app')
            self.assertEqual(origin.count('GET', '/card'), 2)
        finally:
            client.close()
            origin.close()

    def test_concurrent_cold_joiners_issue_one_head(self):
        # Gate the HEAD so all four cold joiners are registered before the
        # single discovery HEAD is allowed to complete.
        gated = GatedHeadOrigin(vary='Accept-Language')
        client = Coalescer(gated.addr, capacity=8)
        try:
            observations = [
                client.join_variant('/card', lang, cls)
                for lang, cls in (
                    ('en', 'web'), ('en', 'app'),
                    ('fr', 'web'), ('fr', 'app'))
            ]
            self.assertTrue(gated.head_started.wait(10))
            time.sleep(0.1)  # let any duplicate HEADs arrive
            self.assertEqual(gated.count('HEAD', '/card'), 1)
            gated.release_head.set()
            for observation in observations:
                observation.read(10)
            self.assertEqual(gated.count('HEAD', '/card'), 1)
            self.assertEqual(gated.count('GET', '/card'), 2)
        finally:
            gated.release_head.set()
            client.close()
            gated.close()


class GatedHeadOrigin(_Server):
    """HEAD blocks on a gate so concurrent cold joiners coalesce."""

    def __init__(self, vary='Accept-Language'):
        self.vary = vary
        self.head_started = threading.Event()
        self.release_head = threading.Event()
        super().__init__(_handler_class(self, self._dispatch))

    def _dispatch(self, handler, method):
        path = handler.path.split('?', 1)[0]
        if method == 'HEAD':
            self.head_started.set()
            self.release_head.wait(30)
            handler.send_response(200)
            handler.send_header('Vary', self.vary)
            handler.send_header('Content-Length', '0')
            handler.end_headers()
            return
        lang = handler.headers.get('Accept-Language') or '-'
        body = ('g|%s|%s' % (path, lang)).encode()
        _send(handler, 200, body, {
            'Vary': self.vary,
            'ETag': '"g-%s"' % lang,
            'Cache-Control': 'max-age=60',
        })

    def close(self):
        super().close(gates=(self.release_head,))


class SlotAndBusyTests(unittest.TestCase):
    def test_new_representation_without_slot_fails_via_read(self):
        origin = HoldCardOrigin()
        client = Coalescer(origin.addr, capacity=1)
        try:
            en = client.join_variant('/card', 'en', 'web')
            self.assertTrue(origin.get_started.wait(10))
            self.assertEqual(origin.count('GET', '/card', 'en'), 1)

            # A new representation cannot be admitted: Busy is delivered by read.
            fr = client.join_variant('/card', 'fr', 'web')
            with self.assertRaises(Busy):
                fr.read(5)
            self.assertEqual(origin.count('GET', '/card', 'fr'), 0)

            # A later same-representation join still shares the in-flight one.
            en_app = client.join_variant('/card', 'en', 'app')
            self.assertEqual(origin.count('GET', '/card', 'en'), 1)

            # An observer timeout does not return the slot or cancel work.
            with self.assertRaises(FuturesTimeout):
                en.read(timeout=0)
            with self.assertRaises(Busy):
                client.join_variant('/other', 'en', 'web').read(5)

            origin.release.set()
            self.assertEqual(en.read(10), Reply(200, HOLD_EN_BODY))
            self.assertEqual(en_app.read(10), Reply(200, HOLD_EN_BODY))

            # Slot is free again: the previously rejected French rep starts.
            self.assertEqual(
                client.join_variant('/card', 'fr', 'web').read(10),
                Reply(200, HOLD_FR_BODY))
        finally:
            origin.release.set()
            client.close()
            origin.close()

    def test_shared_group_slots_apply_to_variant_work(self):
        with TemporaryDirectory() as directory:
            slots = OriginSlots(directory, 1)
            origin = HoldCardOrigin()
            client = Coalescer(origin.addr, capacity=4, slots=slots)
            other = Coalescer(origin.addr, capacity=4, slots=slots)
            try:
                first = client.join_variant('/card', 'en', 'web')
                self.assertTrue(origin.get_started.wait(10))
                # The group has one slot; a second instance's new variant rep
                # is rejected through read even though local capacity is 4.
                second = other.join_variant('/card', 'fr', 'web')
                with self.assertRaises(Busy):
                    second.read(5)
                origin.release.set()
                self.assertEqual(first.read(10), Reply(200, HOLD_EN_BODY))
            finally:
                origin.release.set()
                client.close()
                other.close()
                origin.close()


HOLD_EN_BODY = b'held english representation'
HOLD_FR_BODY = b'held french representation'


class HoldCardOrigin(_Server):
    """All /card GETs block after headers until released; HEAD is immediate."""

    def __init__(self):
        self.get_started = threading.Event()
        self.release = threading.Event()
        super().__init__(_handler_class(self, self._dispatch))

    def _dispatch(self, handler, method):
        path = handler.path.split('?', 1)[0]
        if method == 'HEAD':
            handler.send_response(200)
            handler.send_header('Vary', 'Accept-Language')
            handler.send_header('Content-Length', '0')
            handler.end_headers()
            return
        lang = handler.headers.get('Accept-Language')
        body = HOLD_EN_BODY if lang == 'en' else HOLD_FR_BODY
        handler.send_response(200)
        handler.send_header('Content-Length', str(len(body)))
        handler.send_header('Vary', 'Accept-Language')
        handler.send_header('ETag', '"hold-%s"' % lang)
        handler.send_header('Cache-Control', 'max-age=60')
        handler.end_headers()
        self.get_started.set()
        self.release.wait(30)
        try:
            handler.wfile.write(body)
        except OSError:
            pass

    def close(self):
        super().close(gates=(self.release,))


class CacheAndGenerationTests(unittest.TestCase):
    def test_cache_and_vary_maps_are_capped_at_32_with_lru_eviction(self):
        origin = SimpleVariantOrigin(vary='Accept-Language')
        client = Coalescer(origin.addr, capacity=4)
        try:
            for index in range(35):
                observation = client.join_variant(
                    '/p%d' % index, 'en', 'web')
                self.assertEqual(
                    observation.read(10),
                    Reply(200, ('o|/p%d|en|web' % index).encode()))
            self.assertLessEqual(len(client._vary_cache), 32)
            self.assertLessEqual(len(client._variant_cache), 32)
            self.assertEqual(len(client._vary_cache), 32)
            self.assertEqual(len(client._variant_cache), 32)
            self.assertNotIn((0, '/p0'), client._vary_cache)
            self.assertNotIn((0, '/p0', ('en',)), client._variant_cache)
            # Revisiting an evicted path rediscovers Vary with a new HEAD.
            self.assertEqual(origin.head_count('/p0'), 1)
            self.assertEqual(
                client.join_variant('/p0', 'en', 'web').read(10),
                Reply(200, b'o|/p0|en|web'))
            self.assertEqual(origin.head_count('/p0'), 2)
        finally:
            client.close()
            origin.close()

    def test_generation_switch_isolates_variant_cache_and_discovery(self):
        old = SimpleVariantOrigin(vary='Accept-Language', prefix='old')
        new = SimpleVariantOrigin(vary='Accept-Language', prefix='new')
        now = [500.0]
        client = Coalescer(
            old.addr, capacity=4, variant_clock=lambda: now[0])
        try:
            self.assertEqual(
                client.join_variant('/card', 'en', 'web').read(10),
                Reply(200, b'old|/card|en|web'))
            self.assertIn((0, '/card'), client._vary_cache)
            self.assertIn((0, '/card', ('en',)), client._variant_cache)

            self.assertTrue(client.switch_origin(
                new.addr, '/probe', len(PROBE_BODY), PROBE_SHA))
            self.assertEqual(client._generation, 1)

            # New generation: fresh Vary discovery against the new origin and
            # no sharing of the old cached representation.
            reply = client.join_variant('/card', 'en', 'web').read(10)
            self.assertEqual(reply, Reply(200, b'new|/card|en|web'))
            self.assertEqual(new.head_count('/card'), 1)
            self.assertEqual(new.count('GET', '/card', 'en'), 1)
            self.assertEqual(old.count('GET', '/card', 'en'), 1)
            self.assertIn((1, '/card'), client._vary_cache)
            self.assertIn((1, '/card', ('en',)), client._variant_cache)
            self.assertIn((0, '/card', ('en',)), client._variant_cache)

            # Advancing and revalidating the new generation uses its own tag.
            now[0] += 60
            client.join_variant('/card', 'en', 'web').read(10)
            # max-age=60 with clock advanced 60 -> expired -> conditional GET.
            new_en = [r for r in new.records(
                method='GET', path='/card', lang='en')]
            self.assertEqual(len(new_en), 2)
            self.assertEqual(new_en[-1].inm, '"new-/card-en-web"')
            client.close()
        finally:
            client.close()
            old.close()
            new.close()

    def test_first_304_without_cached_body_fails(self):
        origin = SimpleVariantOrigin(first_get_304=True)
        client = Coalescer(origin.addr, capacity=2)
        try:
            with self.assertRaises(OriginUnavailable):
                client.join_variant('/card', 'en', 'web').read(10)
            # The failed 304 did not poison anything: a later plain GET works.
            origin.first_get_304 = False
            self.assertEqual(
                client.join_variant('/card', 'en', 'web').read(10).status,
                200)
        finally:
            client.close()
            origin.close()

    def test_head_failure_fails_observers_and_next_join_retries(self):
        origin = SimpleVariantOrigin(head_failures=1)
        client = Coalescer(origin.addr, capacity=2)
        try:
            with self.assertRaises(OriginUnavailable):
                client.join_variant('/card', 'en', 'web').read(10)
            # The failed discovery episode sent exactly one HEAD; the next
            # join starts a fresh episode and succeeds.
            self.assertEqual(origin.head_count('/card'), 1)
            self.assertEqual(
                client.join_variant('/card', 'fr', 'app').read(10),
                Reply(200, b'o|/card|fr|app'))
            self.assertEqual(origin.head_count('/card'), 2)
        finally:
            client.close()
            origin.close()

    def test_non_cacheable_200_is_delivered_but_not_cached(self):
        origin = NonCacheableOrigin()
        client = Coalescer(origin.addr, capacity=2)
        try:
            first = client.join_variant('/card', 'en', 'web')
            self.assertEqual(first.read(10), Reply(200, b'non-cacheable'))
            self.assertEqual(origin.count('GET', '/card'), 1)
            second = client.join_variant('/card', 'en', 'web')
            self.assertEqual(second.read(10), Reply(200, b'non-cacheable'))
            self.assertEqual(origin.count('GET', '/card'), 2)
            self.assertEqual(len(client._variant_cache), 0)
        finally:
            client.close()
            origin.close()


class NonCacheableOrigin(_Server):
    """200 with a weak ETag and an out-of-range max-age."""

    def __init__(self):
        super().__init__(_handler_class(self, self._dispatch))

    def _dispatch(self, handler, method):
        path = handler.path.split('?', 1)[0]
        if method == 'HEAD':
            handler.send_response(200)
            handler.send_header('Vary', 'Accept-Language')
            handler.send_header('Content-Length', '0')
            handler.end_headers()
            return
        _send(handler, 200, b'non-cacheable', {
            'Vary': 'Accept-Language',
            'ETag': 'W/"weak-tag"',
            'Cache-Control': 'max-age=61',
        })


if __name__ == '__main__':
    unittest.main(verbosity=2)
