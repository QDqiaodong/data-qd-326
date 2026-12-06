from concurrent.futures import TimeoutError
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

from coalescer import Busy, Coalescer, Reply


@contextmanager
def origin(respond):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            status, body = respond(self.path)
            self.send_response(status)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
        worker.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            worker.join()


def exercise():
    requests = []
    read_started, release = Event(), Event()

    def respond(path):
        requests.append(path)
        read_started.set()
        assert release.wait(2)
        return 200, b'snapshot'

    with origin(respond) as address:
        client = Coalescer(address, capacity=1)
        try:
            first = client.join('/tiles')
            assert read_started.wait(1)
            second = client.join('/tiles')
            try:
                first.read(timeout=0)
            except TimeoutError:
                pass
            else:
                raise AssertionError('origin is still waiting')
            try:
                client.join('/other')
            except Busy:
                pass
            else:
                raise AssertionError('unique key consumed a full slot')
            release.set()
            outcomes = (first.read(2), second.read(2))
            assert requests == ['/tiles']
            assert client.join('/tiles').read(2) == Reply(200, b'snapshot')
            return outcomes, requests
        finally:
            release.set()
            client.close()


if __name__ == '__main__':
    assert exercise() == ((Reply(200, b'snapshot'),) * 2, ['/tiles', '/tiles'])
    print('same_key_reads=1 observer_timeout=isolated other_key=busy after_completion=fresh_read')
