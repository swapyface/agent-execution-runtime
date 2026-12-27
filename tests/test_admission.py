import threading
import unittest
from concurrent.futures import ThreadPoolExecutor, wait

from agent_runtime import AdmissionClosedError, BoundedExecutor, OverloadedError


class AdmissionTests(unittest.TestCase):
    def assert_conserved(self, m):
        self.assertEqual(m.accepted, m.completed + m.failed + m.cancelled + m.outstanding)
        self.assertEqual(m.started, m.completed + m.failed + m.active)
        self.assertLessEqual(m.peak_active, m.max_workers)
        self.assertLessEqual(m.peak_outstanding, m.capacity)

    def test_saturation_and_recovery(self):
        gate = threading.Event()
        started = threading.Event()
        def blocked():
            started.set()
            return gate.wait(5)
        with BoundedExecutor(1, 2) as pool:
            try:
                first = pool.submit(blocked)
                self.assertTrue(started.wait(5))
                queued = [pool.submit(lambda x: x, i) for i in range(2)]
                with self.assertRaises(OverloadedError):
                    pool.submit(lambda: None)
                m = pool.metrics()
                self.assertEqual((m.active, m.pending, m.rejected), (1, 2, 1))
                self.assert_conserved(m)
            finally:
                gate.set()
            self.assertTrue(first.result(5))
            self.assertEqual([f.result(5) for f in queued], [0, 1])
            self.assertEqual(pool.submit(lambda: 42).result(5), 42)
            self.assert_conserved(pool.metrics())

    def test_cancel_releases_slot_without_tombstones(self):
        gate = threading.Event()
        entered = threading.Event()
        def block():
            entered.set()
            gate.wait(5)
        with BoundedExecutor(1, 1) as pool:
            try:
                pool.submit(block)
                self.assertTrue(entered.wait(5))
                for _ in range(500):
                    f = pool.submit(lambda: self.fail("cancelled work ran"))
                    self.assertTrue(f.cancel())
                    self.assertEqual(pool.metrics().pending, 0)
                    self.assertEqual(len(wait([f], timeout=1).done), 1)
                self.assertEqual(pool.metrics().cancelled, 500)
                final = pool.submit(lambda: 9)
            finally:
                gate.set()
            self.assertEqual(final.result(5), 9)
            self.assert_conserved(pool.metrics())

    def test_failure_releases_capacity(self):
        def fail():
            raise RuntimeError("test")
        with BoundedExecutor(1) as pool:
            with self.assertRaises(RuntimeError):
                pool.submit(fail).result(5)
            self.assertEqual(pool.submit(lambda: "ok").result(5), "ok")
            self.assertEqual(pool.metrics().failed, 1)
            self.assert_conserved(pool.metrics())

    def test_shutdown_cancels_queue_not_running_job(self):
        gate = threading.Event()
        entered = threading.Event()
        def block():
            entered.set()
            gate.wait(5)
        with BoundedExecutor(1, 2) as pool:
            try:
                active = pool.submit(block)
                self.assertTrue(entered.wait(5))
                queued = [pool.submit(lambda: 0) for _ in range(2)]
                pool.shutdown(wait=False, cancel_pending=True)
                self.assertEqual(len(wait(queued, timeout=1).done), 2)
                self.assertTrue(all(f.cancelled() for f in queued))
                self.assertFalse(active.cancel())
                with self.assertRaises(AdmissionClosedError):
                    pool.submit(lambda: 1)
            finally:
                gate.set()
            active.result(5)
            self.assertEqual(pool.metrics().rejected_closed, 1)
            self.assert_conserved(pool.metrics())

    def test_concurrent_producer_accounting(self):
        gate = threading.Event()
        def submit(pool):
            try:
                return pool.submit(gate.wait, 5)
            except OverloadedError:
                return None
        with BoundedExecutor(4, 4) as pool:
            try:
                with ThreadPoolExecutor(max_workers=16) as producers:
                    offered = list(producers.map(submit, [pool]*100))
                accepted = [f for f in offered if f is not None]
                self.assertEqual(len(accepted), 8)
                self.assertEqual(pool.metrics().rejected, 92)
                self.assert_conserved(pool.metrics())
            finally:
                gate.set()
            for f in accepted:
                self.assertTrue(f.result(5))
            self.assert_conserved(pool.metrics())

    def test_invalid_limits(self):
        for args in [(0,0), (True,0), (1,-1), (1,False)]:
            with self.assertRaises(ValueError):
                BoundedExecutor(*args)

    def test_worker_cannot_join_itself(self):
        with BoundedExecutor(1) as pool:
            with self.assertRaises(RuntimeError):
                pool.submit(pool.shutdown).result(5)
            self.assertEqual(pool.submit(lambda: 1).result(5), 1)

    def test_cancel_races_with_worker_claim(self):
        with BoundedExecutor(2, 8) as pool:
            for _ in range(30):
                futures = [pool.submit(lambda: 1) for _ in range(10)]
                for future in futures:
                    future.cancel()
                done, pending = wait(futures, timeout=5)
                self.assertFalse(pending)
                self.assertEqual(len(done), 10)
                self.assert_conserved(pool.metrics())
            self.assertEqual(pool.metrics().outstanding, 0)

    def test_fifo_single_worker(self):
        gate = threading.Event()
        entered = threading.Event()
        order = []
        def block():
            entered.set()
            gate.wait(5)
        with BoundedExecutor(1, 3) as pool:
            try:
                pool.submit(block)
                self.assertTrue(entered.wait(5))
                futures = [pool.submit(order.append, i) for i in range(3)]
            finally:
                gate.set()
            for future in futures:
                future.result(5)
            self.assertEqual(order, [0, 1, 2])
            self.assert_conserved(pool.metrics())
