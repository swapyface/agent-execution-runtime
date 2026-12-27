"""Bounded, process-local admission for trusted synchronous work."""
from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import Future
from dataclasses import dataclass
from threading import Condition, Thread, current_thread
from time import monotonic_ns


class OverloadedError(RuntimeError):
    """No admission slot; caller may retry later, never silently enqueue."""


class AdmissionClosedError(RuntimeError):
    """The executor is closed to new submissions."""


@dataclass(frozen=True)
class AdmissionMetrics:
    capacity: int
    max_workers: int
    accepted: int
    rejected: int
    rejected_closed: int
    started: int
    completed: int
    failed: int
    cancelled: int
    active: int
    pending: int
    peak_active: int
    peak_outstanding: int
    queue_wait_total_ns: int
    queue_wait_max_ns: int

    @property
    def outstanding(self) -> int:
        return self.active + self.pending


class BoundedExecutor:
    """Fixed workers and nonblocking admission, with removable cancelled jobs.

    At most max_workers + max_queue accepted jobs can be outstanding.
    max_queue is additional buffering beyond worker slots, not a strict
    bound on the transient number of jobs awaiting an idle worker.
    """
    def __init__(self, max_workers: int, max_queue: int = 0):
        if type(max_workers) is not int or max_workers < 1:
            raise ValueError("max_workers must be a positive integer")
        if type(max_queue) is not int or max_queue < 0:
            raise ValueError("max_queue must be a nonnegative integer")
        self._max_workers = max_workers
        self._capacity = max_workers + max_queue
        self._cv = Condition()
        self._pending = OrderedDict()
        self._closed = False
        self._accepted = self._rejected = self._rejected_closed = 0
        self._started = self._completed = self._failed = self._cancelled = 0
        self._active = self._peak_active = self._peak_outstanding = 0
        self._queue_wait_total_ns = self._queue_wait_max_ns = 0
        self._threads = [Thread(target=self._worker, name=f"agent-admission-{i}")
                         for i in range(max_workers)]
        started = []
        try:
            for thread in self._threads:
                thread.start()
                started.append(thread)
        except BaseException:
            with self._cv:
                self._closed = True
                self._cv.notify_all()
            for thread in started:
                thread.join()
            raise

    def submit(self, fn, /, *args, **kwargs) -> Future:
        if not callable(fn):
            raise TypeError("work must be callable")
        with self._cv:
            if self._closed:
                self._rejected_closed += 1
                raise AdmissionClosedError("executor closed")
            if self._active + len(self._pending) >= self._capacity:
                self._rejected += 1
                raise OverloadedError("admission capacity exhausted")
            future = Future()
            # Register before exposing the Future. The callback removes a
            # cancelled job immediately instead of accumulating tombstones.
            future.add_done_callback(self._remove_cancelled)
            self._pending[future] = (fn, args, kwargs, monotonic_ns())
            self._accepted += 1
            self._peak_outstanding = max(self._peak_outstanding, self._active + len(self._pending))
            self._cv.notify()
            return future

    def _remove_cancelled(self, future):
        if future.cancelled():
            with self._cv:
                if future in self._pending:
                    self._pending.pop(future)
                    self._cancelled += 1
                    # Notify concurrent.futures.wait/as_completed waiters.
                    future.set_running_or_notify_cancel()

    def _worker(self):
        while True:
            with self._cv:
                self._cv.wait_for(lambda: self._pending or self._closed)
                if not self._pending:
                    return
                future, (fn, args, kwargs, enqueued) = self._pending.popitem(last=False)
                if not future.set_running_or_notify_cancel():
                    self._cancelled += 1
                    del future, fn, args, kwargs
                    continue
                self._started += 1
                self._active += 1
                self._peak_active = max(self._peak_active, self._active)
                elapsed = monotonic_ns() - enqueued
                self._queue_wait_total_ns += elapsed
                self._queue_wait_max_ns = max(self._queue_wait_max_ns, elapsed)
            try:
                result = fn(*args, **kwargs)
            except BaseException as error:
                with self._cv:
                    self._active -= 1
                    self._failed += 1
                try:
                    future.set_exception(error)
                except BaseException:
                    # A user Future callback must not kill a worker.
                    pass
            else:
                with self._cv:
                    self._active -= 1
                    self._completed += 1
                try:
                    future.set_result(result)
                except BaseException:
                    pass
            # Do not retain finished work/large results in idle worker locals.
            del future, fn, args, kwargs
            if "result" in locals():
                del result

    def metrics(self) -> AdmissionMetrics:
        with self._cv:
            return AdmissionMetrics(
                self._capacity, self._max_workers, self._accepted,
                self._rejected, self._rejected_closed, self._started,
                self._completed, self._failed, self._cancelled, self._active,
                len(self._pending), self._peak_active, self._peak_outstanding,
                self._queue_wait_total_ns, self._queue_wait_max_ns)

    def shutdown(self, *, wait: bool = True, cancel_pending: bool = False):
        if wait and current_thread() in self._threads:
            raise RuntimeError("worker cannot join its own executor")
        with self._cv:
            self._closed = True
            cancelled = []
            if cancel_pending:
                cancelled = list(self._pending)
                self._cancelled += len(cancelled)
                self._pending.clear()
            self._cv.notify_all()
        # Future callbacks are user code; never execute them under our lock.
        for future in cancelled:
            try:
                future.cancel()
            except BaseException:
                # User callback failure must not abandon remaining cancellations.
                pass
            finally:
                future.set_running_or_notify_cancel()
        if wait:
            for thread in self._threads:
                thread.join()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.shutdown()
