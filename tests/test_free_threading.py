import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from smoldot_light import SmoldotClient


class FreeThreadingTests(unittest.TestCase):
    @staticmethod
    def _drain_unknown_chain(client, start):
        start.wait()
        for _ in range(100):
            try:
                client.drain_responses(0, 1)
            except KeyError:
                continue
            raise AssertionError("expected an unknown chain to raise KeyError")

    def test_import_does_not_enable_the_gil(self):
        self.assertFalse(sys._is_gil_enabled())

    def test_shared_client_handles_concurrent_calls(self):
        client = SmoldotClient()
        workers = 16
        start = threading.Barrier(workers)

        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [
                executor.submit(self._drain_unknown_chain, client, start)
                for _ in range(workers)
            ]
            for future in futures:
                future.result()


if __name__ == "__main__":
    unittest.main()
