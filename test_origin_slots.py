"""Tests for multi-process shared origin slots."""
import os
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from coalescer import Busy, Coalescer, OriginSlots

PROJECT = os.path.dirname(os.path.abspath(__file__))


class ScriptedOrigin:
    """Loopback origin whose named handlers can be held and released.

    Paths in ``held`` block until :meth:`release` is called and then answer 200
    with ``held:<path>``.  A held ``/drop`` path instead shuts the connection
    down, giving the client a transport failure.  Every other path answers
    immediately with ``ok:<path>``.
    """

    def __init__(self, held):
        self.held = frozenset(held)
        self.requests = []
        self.log_lock = threading.Lock()
        self.log_cond = threading.Condition(self.log_lock)
        self.started = {}
        self.gates = {}
        self.state_lock = threading.Lock()
        host = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.0'

            def log_message(self, *_args):
                pass

            def do_GET(self):
                with host.log_cond:
                    host.requests.append(self.path)
                    host.log_cond.notify_all()
                if self.path in host.held:
                    with host.state_lock:
                        started = host.started.setdefault(
                            self.path, threading.Event())
                        gate = host.gates.setdefault(
                            self.path, threading.Event())
                    started.set()
                    gate.wait(60)
                    if self.path.endswith('/drop'):
                        try:
                            self.connection.shutdown(
                                __import__('socket').SHUT_RDWR)
                        except OSError:
                            pass
                        self.close_connection = True
                        return
                    body = ('held:' + self.path).encode('ascii')
                elif self.path == '/empty':
                    body = b''
                else:
                    body = ('ok:' + self.path).encode('ascii')
                try:
                    self.send_response(200)
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={'poll_interval': 0.01},
            daemon=True)
        self.thread.start()
        self.addr = self.server.server_address

    def started_event(self, path):
        with self.state_lock:
            return self.started.setdefault(path, threading.Event())

    def release(self, path):
        with self.state_lock:
            self.gates.setdefault(path, threading.Event()).set()

    def paths(self):
        with self.log_lock:
            return list(self.requests)

    def wait_count(self, path, count, timeout=10):
        deadline = time.monotonic() + timeout
        with self.log_cond:
            while sum(1 for p in self.requests if p == path) < count:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self.log_cond.wait(remaining)
            return sum(1 for p in self.requests if p == path)

    def count(self, path):
        with self.log_lock:
            return sum(1 for p in self.requests if p == path)

    def close(self):
        with self.state_lock:
            for gate in self.gates.values():
                gate.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)


# Each mode is a small gateway process.  Modes that loop over stdin let the
# test drive the next step without guessing at timing.
CHILD = textwrap.dedent('''
    import os
    import sys
    import time
    sys.path.insert(0, {project!r})
    from coalescer import Busy, Coalescer, OriginSlots, OriginUnavailable

    mode = sys.argv[1]
    directory = os.environ['SLOT_DIR']
    addr = ('127.0.0.1', int(os.environ['ORIGIN_PORT']))
    slots = OriginSlots(directory, 2)
    client = Coalescer(addr, capacity=4, slots=slots)


    def idle_forever():
        while True:
            time.sleep(0.05)


    def say(*parts):
        print(*parts, flush=True)


    def attempt(label, target, path):
        try:
            target.join(path)
        except Busy:
            say(label, 'BUSY')
            return None
        say(label, 'JOINED')
        return None


    if mode == 'a':
        client.join('/a')
        child = os.fork()
        if child == 0:
            # Never touches the component; only inherits ordinary fds.
            idle_forever()
        say('FORKED', child)
        idle_forever()

    elif mode == 'b':
        first = client
        other = Coalescer(addr, capacity=4, slots=slots)
        observer_1 = first.join('/b')
        observer_2 = first.join('/b')          # same instance/key: joins
        attempt('B_NEW', other, '/b-new')      # new key, other instance
        attempt('B_OTHER_SAME', other, '/b')   # same key, other instance
        say('B_HELD')
        for line in sys.stdin:
            command = line.strip()
            if command == 'probe':
                attempt('B_PROBE', other, '/b-probe')
            elif command == 'read':
                say('B_OBS1', observer_1.read(60).body.decode('ascii'))
                say('B_OBS2', observer_2.read(60).body.decode('ascii'))
                say('B_READ')
        idle_forever()

    elif mode == 'c':
        attempt('C_B', client, '/b')
        say('C_READY')
        held = None
        for line in sys.stdin:
            command = line.strip()
            if command.startswith('hold '):
                path = command.split(' ', 1)[1]
                try:
                    held = client.join(path)
                except Busy:
                    say('C_HOLD', 'BUSY')
                else:
                    say('C_HOLD', 'JOINED')
            elif command.startswith('drop '):
                path = command.split(' ', 1)[1]
                try:
                    client.join(path)
                except Busy:
                    say('C_DROP', 'BUSY')
                    continue
                say('C_DROP_STARTED')
                try:
                    held.read(60)
                except OriginUnavailable:
                    say('C_DROP', 'FAILED')
                else:
                    say('C_DROP', 'OK')
            elif command.startswith('after '):
                path = command.split(' ', 1)[1]
                try:
                    say('C_AFTER', client.join(path).read(60).body.decode('ascii'))
                except Busy:
                    say('C_AFTER', 'BUSY')
            elif command == 'read':
                say('C_READ', held.read(60).body.decode('ascii'))
        idle_forever()

    elif mode == 'reopen':
        say('D_READY')
        for line in sys.stdin:
            command = line.strip()
            if command.startswith('read '):
                path = command.split(' ', 1)[1]
                try:
                    say('D_READ', client.join(path).read(60).body.decode('ascii'))
                except Busy:
                    say('D_READ', 'BUSY')
        idle_forever()
''')


class _Proc:
    def __init__(self, popen):
        self.popen = popen

    def send(self, command):
        self.popen.stdin.write(command + '\n')
        self.popen.stdin.flush()

    def expect(self, prefix, timeout=25):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            line = self.popen.stdout.readline()
            if not line:
                break
            line = line.strip()
            if line.split(' ')[0] == prefix:
                return line
        raise AssertionError(
            'did not see %r; stderr=%r' % (prefix, self.popen.stderr.read()))

    def kill(self):
        if self.popen.poll() is None:
            self.popen.kill()
            self.popen.wait(10)
        for stream in (self.popen.stdin, self.popen.stdout, self.popen.stderr):
            try:
                stream.close()
            except Exception:
                pass


class OriginSlotsValidationTests(unittest.TestCase):
    def test_limit_validation_and_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            for bad in (0, 65, -1, True, False, 1.0, '4', None):
                with self.assertRaises(ValueError):
                    OriginSlots(directory, bad)
            self.assertEqual(OriginSlots(directory, 2).limit, 2)
            self.assertEqual(OriginSlots(directory, 2).limit, 2)
            with self.assertRaises(ValueError):
                OriginSlots(directory, 3)
            # A directory with a nonzero limit only accepts its own value.
            other = tempfile.mkdtemp()
            try:
                OriginSlots(other, 5)
                with self.assertRaises(ValueError):
                    OriginSlots(other, 2)
            finally:
                __import__('shutil').rmtree(other)

    def test_directory_validation(self):
        with tempfile.TemporaryDirectory() as directory:
            for value in (os.path.join(directory, 'missing'), object(), None, 3):
                with self.assertRaises(ValueError):
                    OriginSlots(value, 2)

    def test_conflicting_limit_across_processes(self):
        with tempfile.TemporaryDirectory() as directory:
            OriginSlots(directory, 2)
            script = textwrap.dedent('''
                import sys
                sys.path.insert(0, %r)
                from coalescer import OriginSlots
                try:
                    OriginSlots(%r, 3)
                except ValueError:
                    print('conflict')
            ''' % (PROJECT, directory))
            output = subprocess.run(
                [sys.executable, '-I', '-c', script],
                capture_output=True, text=True, timeout=30)
            self.assertEqual(output.stdout.strip(), 'conflict', output.stderr)

    def test_concurrent_first_open_establishes_one_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            script = textwrap.dedent('''
                import sys
                sys.path.insert(0, %r)
                from coalescer import OriginSlots
                slots = OriginSlots(%r, 2)
                print(slots.limit)
            ''' % (PROJECT, directory))
            procs = [
                subprocess.Popen([sys.executable, '-I', '-c', script],
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                 text=True)
                for _ in range(6)
            ]
            for proc in procs:
                out, err = proc.communicate(timeout=30)
                self.assertEqual(out.strip(), '2', err)
                self.assertEqual(proc.returncode, 0)
            self.assertEqual(OriginSlots(directory, 2).limit, 2)
            with self.assertRaises(ValueError):
                OriginSlots(directory, 4)


class CoalescerSlotsTests(unittest.TestCase):
    def test_separate_instances_take_separate_slots_even_same_key(self):
        with tempfile.TemporaryDirectory() as directory:
            origin = ScriptedOrigin(held=['/a'])
            slots = OriginSlots(directory, 2)
            first = Coalescer(origin.addr, capacity=4, slots=slots)
            second = Coalescer(origin.addr, capacity=4, slots=slots)
            try:
                same_one = first.join('/a')
                same_two = first.join('/a')
                self.assertTrue(origin.started_event('/a').wait(10))
                # A different instance entering the same key is not merged; it
                # takes the other group slot and issues its own GET.
                other = second.join('/a')
                self.assertEqual(origin.wait_count('/a', 2), 2)
                # The group is now full, but an same-key join inside an
                # instance that already accepted that key still coalesces.
                self.assertIsInstance(first.join('/a'), type(same_one))
                with self.assertRaises(Busy):
                    second.join('/free')
                origin.release('/a')
                self.assertEqual(same_one.read(10).body, b'held:/a')
                self.assertEqual(same_two.read(10).body, b'held:/a')
                self.assertEqual(other.read(10).body, b'held:/a')
                self.assertEqual(second.join('/free').read(10).body,
                                 b'ok:/free')
            finally:
                origin.release('/a')
                origin.close()
                first.close()
                second.close()

    def test_close_releases_only_own_slots(self):
        with tempfile.TemporaryDirectory() as directory:
            origin = ScriptedOrigin(held=['/a', '/b'])
            slots = OriginSlots(directory, 2)
            first = Coalescer(origin.addr, capacity=4, slots=slots)
            second = Coalescer(origin.addr, capacity=4, slots=slots)
            try:
                first_obs = first.join('/a')
                second_obs = second.join('/b')
                self.assertTrue(origin.started_event('/a').wait(10))
                self.assertTrue(origin.started_event('/b').wait(10))
                origin.release('/a')
                self.assertEqual(first_obs.read(10).body, b'held:/a')
                # Closing the first instance waits for and returns its own work;
                # the second instance keeps its slot and its reader.
                first.close()
                joined = second.join('/b')
                origin.release('/b')
                self.assertEqual(second_obs.read(10).body, b'held:/b')
                self.assertEqual(joined.read(10).body, b'held:/b')
            finally:
                origin.release('/a')
                origin.release('/b')
                origin.close()
                first.close()
                second.close()

    def test_observer_timeout_does_not_return_slot(self):
        with tempfile.TemporaryDirectory() as directory:
            origin = ScriptedOrigin(held=['/a'])
            slots = OriginSlots(directory, 1)
            client = Coalescer(origin.addr, capacity=4, slots=slots)
            try:
                held = client.join('/a')
                self.assertTrue(origin.started_event('/a').wait(10))
                with self.assertRaises(Exception):
                    held.read(0)
                with self.assertRaises(Busy):
                    client.join('/free')
                origin.release('/a')
                self.assertEqual(held.read(10).body, b'held:/a')
                self.assertEqual(client.join('/free').read(10).body,
                                 b'ok:/free')
            finally:
                origin.release('/a')
                origin.close()
                client.close()

    def test_result_readable_means_slot_already_free(self):
        with tempfile.TemporaryDirectory() as directory:
            origin = ScriptedOrigin(held=['/a'])
            slots = OriginSlots(directory, 1)
            client = Coalescer(origin.addr, capacity=4, slots=slots)
            other = Coalescer(origin.addr, capacity=4, slots=slots)
            try:
                held = client.join('/a')
                self.assertTrue(origin.started_event('/a').wait(10))
                origin.release('/a')
                self.assertEqual(held.read(10).body, b'held:/a')
                # Without any observer wait after this, the slot is free for a
                # different instance immediately.
                self.assertEqual(other.join('/free').read(10).body,
                                 b'ok:/free')
            finally:
                origin.release('/a')
                origin.close()
                client.close()
                other.close()

    def test_switch_probe_takes_and_returns_a_slot(self):
        import hashlib
        empty = hashlib.sha256(b'').hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            origin = ScriptedOrigin(held=['/a', '/probe'])
            slots = OriginSlots(directory, 1)
            client = Coalescer(origin.addr, capacity=4, slots=slots)
            observed = {}
            try:
                held = client.join('/a')
                self.assertTrue(origin.started_event('/a').wait(10))
                with self.assertRaises(Busy):
                    client.switch_origin(origin.addr, '/probe', 0, empty)
                self.assertEqual(origin.count('/probe'), 0)
                origin.release('/a')
                self.assertEqual(held.read(10).body, b'held:/a')

                def probe():
                    observed['result'] = client.switch_origin(
                        origin.addr, '/probe', 0, empty)

                prober = threading.Thread(target=probe)
                prober.start()
                self.assertEqual(origin.wait_count('/probe', 1), 1)
                with self.assertRaises(Busy):
                    client.join('/free')
                origin.release('/probe')
                prober.join(10)
                # Manifest mismatch, so the probe reports False, yet its slot
                # was returned: new work can now start.
                self.assertIs(observed['result'], False)
                self.assertEqual(client.join('/free').read(10).body,
                                 b'ok:/free')
            finally:
                origin.release('/a')
                origin.release('/probe')
                origin.close()
                client.close()

    def test_forked_component_child_gets_its_own_view(self):
        with tempfile.TemporaryDirectory() as directory:
            origin = ScriptedOrigin(held=['/a'])
            slots = OriginSlots(directory, 1)
            parent = Coalescer(origin.addr, capacity=4, slots=slots)
            try:
                held = parent.join('/a')
                self.assertTrue(origin.started_event('/a').wait(10))
                read_fd, write_fd = os.pipe()
                pid = os.fork()
                if pid == 0:  # pragma: no cover - runs in the child
                    os.close(read_fd)
                    try:
                        child = Coalescer(origin.addr, capacity=4, slots=slots)
                        try:
                            child.join('/child')
                        except Busy:
                            os.write(write_fd, b'busy')
                        else:
                            os.write(write_fd, b'joined')
                            child.join('/child').read(30)
                        child.close()
                    finally:
                        os._exit(0)
                os.close(write_fd)
                with os.fdopen(read_fd, 'rb') as stream:
                    self.assertEqual(stream.read(), b'busy')
                os.waitpid(pid, 0)
                origin.release('/a')
                self.assertEqual(held.read(10).body, b'held:/a')
                self.assertEqual(
                    parent.join('/free').read(10).body, b'ok:/free')
            finally:
                origin.release('/a')
                origin.close()
                parent.close()

    def test_verified_read_takes_a_slot(self):
        import hashlib
        body = b'held:/v'
        digest = hashlib.sha256(body).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            origin = ScriptedOrigin(held=['/v'])
            slots = OriginSlots(directory, 1)
            client = Coalescer(origin.addr, capacity=4, slots=slots)
            try:
                observation = client.join_verified('/v', len(body), digest)
                self.assertTrue(origin.started_event('/v').wait(10))
                with self.assertRaises(Busy):
                    client.join_verified('/v2', 0,
                                         hashlib.sha256(b'').hexdigest())
                origin.release('/v')
                self.assertEqual(observation.read(10).body, body)
                empty = hashlib.sha256(b'').hexdigest()
                self.assertEqual(
                    client.join_verified('/empty', 0, empty).read(10).body,
                    b'')
            finally:
                origin.release('/v')
                origin.close()
                client.close()

    def test_verified_failure_returns_slot(self):
        import hashlib
        with tempfile.TemporaryDirectory() as directory:
            origin = ScriptedOrigin(held=['/v'])
            slots = OriginSlots(directory, 1)
            client = Coalescer(origin.addr, capacity=4, slots=slots)
            try:
                observation = client.join_verified(
                    '/v', 3, hashlib.sha256(b'xyz').hexdigest())
                self.assertTrue(origin.started_event('/v').wait(10))
                origin.release('/v')
                with self.assertRaises(Exception):
                    observation.read(10)
                self.assertEqual(
                    client.join('/free').read(10).body, b'ok:/free')
            finally:
                origin.release('/v')
                origin.close()
                client.close()


class MultiProcessScenarioTests(unittest.TestCase):
    def _spawn(self, mode, directory, origin):
        env = dict(os.environ, SLOT_DIR=directory,
                   ORIGIN_PORT=str(origin.addr[1]))
        popen = subprocess.Popen(
            [sys.executable, '-I', '-c', CHILD.format(project=PROJECT), mode],
            env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True)
        return _Proc(popen)

    def test_two_slots_three_processes_kill_and_fork(self):
        with tempfile.TemporaryDirectory() as directory:
            origin = ScriptedOrigin(held=['/a', '/b', '/c', '/c-drop'])
            procs = []
            fork_pid = None
            try:
                a = self._spawn('a', directory, origin)
                procs.append(a)
                line = a.expect('FORKED')
                fork_pid = int(line.split()[1])
                self.assertTrue(origin.started_event('/a').wait(10))

                b = self._spawn('b', directory, origin)
                procs.append(b)
                self.assertTrue(origin.started_event('/b').wait(10))
                self.assertIn(b.expect('B_NEW'), ('B_NEW BUSY',))
                self.assertIn(b.expect('B_OTHER_SAME'), ('B_OTHER_SAME BUSY',))
                b.expect('B_HELD')

                c = self._spawn('c', directory, origin)
                procs.append(c)
                self.assertIn(c.expect('C_B'), ('C_B BUSY',))
                c.expect('C_READY')

                # Full group: only the first two GETs reached the origin.
                self.assertEqual(sorted(origin.paths()), ['/a', '/b'])
                self.assertEqual(origin.count('/a'), 1)
                self.assertEqual(origin.count('/b'), 1)

                # Kill A.  Its forked child survives holding inherited slot-file
                # and socket descriptors, yet A's slot must free immediately.
                a.kill()
                os.kill(fork_pid, 0)  # the forked child is still alive
                # The origin now lets the orphaned /a GET finish; that must not
                # make another request appear.
                origin.release('/a')

                c.send('hold /c')
                self.assertIn(c.expect('C_HOLD'), ('C_HOLD JOINED',))
                self.assertTrue(origin.started_event('/c').wait(10))
                # The freed slot was taken without waiting for any lease.
                os.kill(fork_pid, 0)
                inherited = os.listdir('/proc/%d/fd' % fork_pid)
                self.assertGreater(len(inherited), 0)

                # B still holds /b, C now holds /c: no slot for a new key.
                b.send('probe')
                self.assertIn(b.expect('B_PROBE'), ('B_PROBE BUSY',))
                self.assertEqual(origin.count('/b-probe'), 0)

                # Release /b: both of B's observers read the one shared result.
                origin.release('/b')
                b.send('read')
                self.assertIn(b.expect('B_OBS1'), ('B_OBS1 held:/b',))
                self.assertIn(b.expect('B_OBS2'), ('B_OBS2 held:/b',))
                b.expect('B_READ')

                # C starts a fresh key that fails at the origin; the failure
                # still returns its slot, so the group accepts more work.
                c.send('drop /c-drop')
                self.assertTrue(origin.started_event('/c-drop').wait(10))
                c.expect('C_DROP_STARTED')
                origin.release('/c-drop')
                self.assertIn(c.expect('C_DROP'), ('C_DROP FAILED',))
                c.send('after /c-after')
                self.assertIn(c.expect('C_AFTER'), ('C_AFTER ok:/c-after',))

                # C's failed key returned its slot, so B can now start a new
                # key while C still keeps the other slot.
                b.send('probe')
                self.assertIn(b.expect('B_PROBE'), ('B_PROBE JOINED',))
                self.assertEqual(origin.wait_count('/b-probe', 1), 1)

                # Reopen the group from a brand new process: it accepts work.
                d = self._spawn('reopen', directory, origin)
                procs.append(d)
                d.expect('D_READY')
                d.send('read /d')
                self.assertIn(d.expect('D_READ'), ('D_READ ok:/d',))

                # A's old /a GET was actually released by the origin; the
                # rejected attempts never issued requests.
                self.assertEqual(origin.count('/a'), 1)
                self.assertEqual(origin.count('/c'), 1)
                self.assertEqual(origin.count('/c-drop'), 1)
                self.assertEqual(origin.count('/c-after'), 1)
                self.assertEqual(origin.count('/d'), 1)
                self.assertEqual(origin.count('/b-probe'), 1)
                for rejected in ('/b-new', '/b-other', '/probe'):
                    self.assertEqual(origin.count(rejected), 0)
            finally:
                for proc in procs:
                    proc.kill()
                if fork_pid is not None:
                    try:
                        os.kill(fork_pid, 9)
                    except ProcessLookupError:
                        pass
                origin.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
