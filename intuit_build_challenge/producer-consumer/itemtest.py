import logging
import threading
import unittest
from datetime import datetime

from item import (
    DataTransferManager, Item, QueueClosedError, QueueTimeoutError
, SharedQueue, ThreadStopRequested, TransferPolicy, WorkerCrashedError
)


def setUpModule() -> None:
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(logging.NullHandler())
    root.setLevel(logging.CRITICAL)


class TestSharedQueue(unittest.TestCase):
    def test_fifo_and_close_semantics(self):
        q = SharedQueue(capacity=2)
        stop_event = threading.Event()

        a, b = Item(1, 'a', description='a', timestamp=datetime.now()), Item(2, 'b', description='b',
                                                                             timestamp=datetime.now())

        q.enqueue(a, timeout=10, stop_event=stop_event)
        q.enqueue(b, timeout=10, stop_event=stop_event)

        out1 = q.dequeue(timeout=1, stop_event=stop_event)
        out2 = q.dequeue(timeout=1, stop_event=stop_event)

        self.assertEqual(out1.id, 1)
        self.assertEqual(out2.id, 2)

        q.close()

        out3 = q.dequeue(timeout=0.1, stop_event=stop_event)

        self.assertIsNone(out3)


class TestEndToEndTransfer(unittest.TestCase):
    def test_end_to_end_small_transfer(self):
        n = 50
        source = [Item(id=i, name=f'item is {i}', description=f"item-{i}", timestamp=datetime.now()) for i in
                  range(1, n + 1)]
        dest: list[Item] = []

        mgr = DataTransferManager(
            sourceContainer=source,
            destinationContainer=dest,
            sharedQueue=SharedQueue(capacity=3),
            policy=TransferPolicy(enqueue_timeout_sec=1, dequeue_timeout_sec=1, status_interval_sec=0.1)

        )

        mgr.startTransfer()
        mgr.waitForCompletion(timeout=5)
        mgr.verify_transfer(strict_order=True)


if __name__ == "__main__":
    unittest.main()