import unittest

from coalescer import Coalescer, OriginUnavailable, Reply
from demo import exercise, origin


class CoalescerTests(unittest.TestCase):
    def test_observers_share_real_read_and_independent_deadlines(self):
        self.assertEqual(exercise(), ((Reply(200, b'snapshot'),) * 2, ['/tiles', '/tiles']))

    def test_failed_origin_read_releases_capacity(self):
        responses = iter([(200, b'x' * 65537), (404, b'absent')])
        with origin(lambda _: next(responses)) as address:
            client = Coalescer(address, capacity=1)
            try:
                with self.assertRaises(OriginUnavailable):
                    client.join('/tile').read(2)
                self.assertEqual(client.join('/tile').read(2), Reply(404, b'absent'))
            finally:
                client.close()
