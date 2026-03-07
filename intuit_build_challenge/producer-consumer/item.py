########################################
# DEPENDENCY
########################################

import time
import threading
from datetime import datetime, timezone
import logging
import argparse
import sys
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional, Tuple


########################################
# CUSTOM EXCEPTIONS
########################################

# class ItemError(Exception):
# 	"""Base exception for item-related errors."""
# 	pass

class DataTransferError(Exception):
    """Base exception for errors during data transfer in the producer-consumer system."""


class QueueClosedError(DataTransferError):
    """Raised when enqueue is attempted on a queue which is closed."""


class QueueTimeoutError(DataTransferError):
    """Raised when queue operation exceeds timeout"""


class ThreadStopRequested(DataTransferError):
    """Raised when a thread is requested to stop."""


class WorkerCrashedError(DataTransferError):
    """Raised when a thread crashes."""


## need to add more exceptions here as we go along

def configure_logging(level: str = "INFO") -> None:
    """Configures logging for the multithreading application."""
    lvl = getattr(logging, level.upper(), logging.INFO)
    root = logging.getLogger()
    root.setLevel(lvl)

    # to avoid duplicate handlers in case of multiple calls to configure_logging
    if root.handlers:
        return

    handler = logging.StreamHandler(sys.stdout)

    fmt = "%(asctime)s - %(levelname)-7s - %(threadName)s - %(name)s - %(message)s"
    handler.setFormatter(logging.Formatter(fmt))
    root.addHandler(handler)


@dataclass(frozen=True, slots=True)
class Item:
    """A simple item for the producer-consumer system."""
    id: int
    name: str
    description: str
    timestamp: field(default_factory=lambda: datetime.now(timezone.utc))


class SharedQueue:

    def __init__(self, capacity: int = 10) -> None:
        if (capacity <= 0):
            raise ValueError("Capacity must be a positive integer.")
        self._capacity: int = capacity
        self._q: Deque[Item] = deque()
        self._closed: bool = False
        self._cond = threading.Condition(threading.Lock())

        self._enqueued_total = 0
        self._dequeued_total = 0
        self._logger = logging.getLogger(self.__class__.__name__)

    @property
    def capacity(self) -> int:
        return self._capacity

    def close(self) -> None:
        with self._cond:
            if not self._closed:
                self._closed = True
                self._logger.info("Queue closed.")
            self._cond.notify_all()

    def wake_all(self) -> None:
        with self._cond:
            self._cond.notify_all()

    def size(self) -> int:
        with self._cond:
            return len(self._q)

    def getQueueStatus(self) -> Dict[str, Any]:
        with self._cond:
            size = len(self._q)
            return {
                "size": size,
                "capacity": self._capacity,
                "closed": self._closed,
                "is_full": size >= self._capacity,
                "is_empty": size == 0,
                "enqueued_total": self._enqueued_total,
                "dequeued_total": self._dequeued_total
            }

    def enqueue(self, item: Item, timeout: Optional[float] = None, stop_event: Optional[threading.Event] = None):

        deadline = None if timeout is None else time.monotonic() + timeout

        with self._cond:
            if self._closed:
                raise QueueClosedError("Cannot enqueue to a closed queue.")

            while len(self._q) >= self._capacity:
                if stop_event is not None and stop_event.is_set():
                    raise ThreadStopRequested("Enqueue operation stopped by request.")

                if self._closed:
                    raise QueueClosedError("Queue closed while waiting to enqueue.")

                if deadline is None:
                    self._logger.debug("Producer waiting : Queue full (size=%d)", len(self._q))
                    self._cond.wait()
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise QueueTimeoutError("Enqueue operation timed out.")
                    self._logger.debug("Producer waiting with timeout %.2f seconds : Queue full (size=%d)",
                                       len(self._q))
                    self._cond.wait(timeout=remaining)

            if self._closed:
                raise QueueClosedError("Cannot enqueue to a closed queue.")

            self._q.append(item)
            self._enqueued_total += 1
            self._logger.info("Enqueued item: %s (size=%d)", item.id, len(self._q))
            self._cond.notify_all()

    def dequeue(self, timeout: Optional[float] = None, stop_event: Optional[threading.Event] = None) -> Optional[Item]:
        deadline = None if timeout is None else time.monotonic() + timeout

        with self._cond:
            while len(self._q) == 0 and not self._closed:
                if stop_event is not None and stop_event.is_set():
                    raise ThreadStopRequested("Dequeue operation stopped by request.")

                if deadline is None:
                    self._logger.debug("Consumer waiting : Queue empty")
                    self._cond.wait()
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        print(remaining, self.getQueueStatus())
                        raise QueueTimeoutError("Dequeue operation timed out.")
                    self._logger.debug("Consumer waiting with timeout %.2f seconds : Queue empty", remaining)
                    self._cond.wait(timeout=remaining)

            if len(self._q) == 0 and self._closed:
                return None

            item = self._q.popleft()
            self._dequeued_total += 1
            self._logger.info("Dequeued item: %s (size=%d)", item.id, len(self._q))
            self._cond.notify_all()
            return item


@dataclass(frozen=True, slots=True)
class TransferPolicy:
    """Defines the policy for data transfer between producer and consumer."""
    enqueue_timeout_sec: Optional[float] = 2.0
    dequeue_timeout_sec: Optional[float] = 2.0
    max_timeouts_before_fail: int = 3
    stop_on_worker_error: bool = True
    status_interval_sec: float = 0.5


class Producer:
    """Producer thread that generates items and enqueues them to the shared queue."""

    def __init__(self, sourceContainer: List[Item], sharedQueue: SharedQueue, policy: TransferPolicy,
                 stop_event: threading.Event) -> None:

        self.sourceContainer = sourceContainer
        self._sharedQueue = sharedQueue
        self._stop_event = stop_event
        self._policy = policy

        self.produced_count = 0
        self.last_produced_id: Optional[int] = None
        self._logger = logging.getLogger(self.__class__.__name__)

    def run(self) -> None:
        timeouts = 0
        self._logger.info("Producer started. (items=%d)", len(self.sourceContainer))

        try:
            for item in self.sourceContainer:
                if self._stop_event.is_set():
                    raise ThreadStopRequested("Producer stopping as stop event is set before enqueue.")

                while True:
                    try:
                        self._sharedQueue.enqueue(item, timeout=self._policy.enqueue_timeout_sec,
                                                  stop_event=self._stop_event)
                        self.produced_count += 1
                        self.last_produced_id = item.id
                        timeouts = 0
                        break
                    except QueueTimeoutError as e:
                        timeouts += 1
                        self._logger.warning("Producer enqueue timeout #%d for item %s: %s", timeouts, item.id, str(e))
                        if timeouts >= self._policy.max_timeouts_before_fail:
                            raise QueueTimeoutError(
                                f"Producer failed to enqueue item {item.id} after {timeouts} timeouts.")

                    except QueueClosedError:
                        return  # someone killed the queue

            self._logger.info("Producer finished producing all items. ")
            self._sharedQueue.close()  # signal that no more items will be produced

        except ThreadStopRequested:
            self._logger.info("Producer stopping as stop event is set. ")
            self._sharedQueue.close()

        except Exception:
            self._logger.exception("Producer encountered an error and is stopping.")
            self._sharedQueue.close()
            raise
        finally:
            self._logger.info("Producer exiting. Produced %d items.", self.produced_count)


class Consumer:

    def __init__(self, sharedQueue: SharedQueue, destinationContainer: List[Item], policy: TransferPolicy,
                 stop_event: threading.Event) -> None:
        self.sharedQueue = sharedQueue
        self.stop_event = stop_event
        self.policy = policy
        self.destinationContainer = destinationContainer

        self.consumed_count = 0
        self.last_consumed_id: Optional[int] = None
        self._logger = logging.getLogger(self.__class__.__name__)

    def run(self) -> None:
        timeouts = 0
        self._logger.info("Consumer started.")
        try:
            while True:
                if self.stop_event.is_set():
                    raise ThreadStopRequested("Consumer stopping as stop event is set before dequeue.")

                try:
                    item = self.sharedQueue.dequeue(timeout=self.policy.dequeue_timeout_sec, stop_event=self.stop_event)
                    if item is None:
                        self._logger.info("Consumer detected queue closed and empty. Stopping.")
                        break  # queue is closed and empty, we are done

                    self.destinationContainer.append(item)
                    self.consumed_count += 1
                    self.last_consumed_id = item.id
                    timeouts = 0

                except QueueTimeoutError as e:
                    timeouts += 1
                    self._logger.warning("Consumer dequeue timeout #%d: %s", timeouts, str(e))
                    if timeouts >= self.policy.max_timeouts_before_fail:
                        raise QueueTimeoutError(f"Consumer failed to dequeue after {timeouts} timeouts.")

                except QueueClosedError:
                    self._logger.info("Consumer detected queue closed. Stopping.")
                    break  # queue was closed while waiting, we are done

        except ThreadStopRequested:
            self._logger.info("Consumer stopping as stop event is set. ")

        except Exception:
            self._logger.exception("Consumer encountered an error and is stopping.")
            raise
        finally:
            self._logger.info("Consumer exiting. Consumed %d items.", self.consumed_count)


class _WorkerThread(threading.Thread):
    """Base class for producer and consumer threads."""

    def __init__(self, target, name: str):
        super().__init__(name=name, daemon=False)
        self._target_callable = target
        self.exc: Optional[BaseException] = None

    def run(self) -> None:
        try:
            self._target_callable()
        except Exception as e:
            self.exc = e


class DataTransferManager:
    """Manages the producer and consumer threads and the shared queue."""

    def __init__(self, sourceContainer: List[Item], destinationContainer: List[Item], policy: TransferPolicy,
                 sharedQueue: SharedQueue) -> None:
        self.sourceContainer = sourceContainer
        self.destinationContainer = destinationContainer
        self.sharedQueue = sharedQueue
        self.policy = policy

        self.stop_event = threading.Event()
        self._logger = logging.getLogger(self.__class__.__name__)

        self._producer = Producer(sourceContainer, sharedQueue, policy, self.stop_event)
        self._consumer = Consumer(sharedQueue, destinationContainer, policy, self.stop_event)

        self._producer_thread = _WorkerThread(target=self._producer.run, name="ProducerThread")
        self._consumer_thread = _WorkerThread(target=self._consumer.run, name="ConsumerThread")

        self._start_time: Optional[float] = None

    def startTransfer(self) -> None:
        self._logger.info("Starting data transfer.")
        self._start_time = time.monotonic()
        self._producer_thread.start()
        self._consumer_thread.start()

    def stopTransfer(self) -> None:
        self._logger.info("Stop data transfer.")
        self.stop_event.set()
        self.sharedQueue.close()
        self.sharedQueue.wake_all()

    def getQueueStatus(self) -> Dict[str, Any]:
        status = self.sharedQueue.getQueueStatus()
        status.update({
            'produced_count': self._producer.produced_count,
            'consumed_count': self._consumer.consumed_count,
            'last_produced_id': self._producer.last_produced_id,
            'last_consumed_id': self._consumer.last_consumed_id,
            'producer_alive': self._producer_thread.is_alive(),
            'consumer_alive': self._consumer_thread.is_alive(),
            'stop_requested': self.stop_event.is_set()

        })
        if self._start_time is not None:
            status['elapsed_sec'] = round(time.monotonic() - self._start_time, 3)
        return status

    def waitForCompletion(self, timeout: Optional[float] = None) -> None:

        self._logger.info("Waiting for data transfer completion.")
        self._producer_thread.join(timeout=timeout)
        self._consumer_thread.join(timeout=timeout)

        if self._producer_thread.is_alive() or self._consumer_thread.is_alive():
            self.stopTransfer()
            raise ThreadStopRequested("Data transfer did not complete within the specified timeout and was stopped.")

        excs: List[Tuple[str, BaseException]] = []

        if self._producer_thread.exc is not None:
            excs.append(("Producer", self._producer_thread.exc))
        if self._consumer_thread.exc is not None:
            excs.append(("Consumer", self._consumer_thread.exc))

        if excs:
            msg_lines = ['one or more workers crashed']

            for who, e in excs:
                msg_lines.append(f"{who} thread error: {str(e)}")
            msg = "\n".join(msg_lines)

            if (self.policy.stop_on_worker_error):
                self.stopTransfer()

            raise WorkerCrashedError(msg)

        self._logger.info("Transfer completed")

    def verify_transfer(self, strict_order: bool = True) -> None:
        if (len(self.destinationContainer) != len(self.sourceContainer)):
            raise AssertionError(f'destination size mismatch with source')

        if strict_order:
            src_ids = [it.id for it in self.sourceContainer]
            dst_ids = [it.id for it in self.destinationContainer]
            if src_ids != dst_ids:
                raise AssertionError(f'Item order mismatch')


######MAIN

def _make_sample_items(n: int) -> List[Item]:
    return [Item(id=i, name=f'item is {i}', description=f"item-{i}", timestamp=datetime.now()) for i in range(1, n + 1)]


def run_demo(n_items: int = 15, capacity: int = 10, log_level: str = 'INFO', status_interval: float = 0.5) -> None:
    configure_logging(log_level)
    logger = logging.getLogger('demo')

    source = _make_sample_items(n_items)
    destination: List[Item] = []
    shared = SharedQueue(capacity=capacity)
    policy = TransferPolicy(status_interval_sec=status_interval)

    mgr = DataTransferManager(sourceContainer=source, destinationContainer=destination, policy=policy,
                              sharedQueue=shared)
    mgr.startTransfer()

    try:
        while True:
            st = mgr.getQueueStatus()

            if not st['producer_alive'] and not st['consumer_alive']:
                break

            time.sleep(5)

        mgr.waitForCompletion(timeout=30)
        mgr.verify_transfer(strict_order=True)

        logger.info("Data transfer successful and verified. Total items transferred: %d", len(destination))

    except KeyboardInterrupt:
        logger.info("Demo interrupted by user. Stopping transfer.")
        mgr.stopTransfer()
        try:
            mgr.waitForCompletion(timeout=5)
        except Exception:
            logger.exception("error during shutdown")

    except Exception:
        logger.exception('demo failed')
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description='producer consumer demo')
    parser.add_argument("--items", type=int, default=50, help="Number of items")

    parser.add_argument("--capacity", type=int, default=10, help="SharedQueue capacity")
    parser.add_argument('--log-level', type=str, default="INFO", help='Logging level')
    parser.add_argument('--status-interval', type=float, default=0.5, help='secs between items')

    args = parser.parse_args()

    run_demo(n_items=args.items, capacity=args.capacity, log_level=args.log_level, status_interval=args.status_interval)


if __name__ == "__main__":
    main()