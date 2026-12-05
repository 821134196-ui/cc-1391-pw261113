"""后台预取调度器：优先级、去重、等待、失败重提、跨版本并行。"""

import threading
import unittest

from pointwise import LocalStore
from pointwise.prefetch import PrefetchScheduler
from tests._base import BLOCK, TempRepoFixture, make_data


class PrefetchTests(TempRepoFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.data = make_data(seed=11, size=BLOCK * 5)
        self.manifest = self.publish("f", self.data, "v1")
        self.store = self.make_store()
        self.m = self.store.resolve("f")

    def test_hot_jumps_queue(self):
        sch = PrefetchScheduler(self.store)
        order = []
        original = self.store.ensure_block

        def spy(manifest, index):
            result = original(manifest, index)
            order.append(index)
            return result

        self.store.ensure_block = spy
        sch.start()
        try:
            sch.submit(self.m, 1)
            sch.submit(self.m, 2)
            sch.submit(self.m, 4, hot=True)  # 插队到最前
            self.assertTrue(sch.wait_all(self.m, timeout=10))
        finally:
            sch.shutdown()
        self.assertEqual(order[0], 4)
        self.assertEqual(sorted(order[1:]), [1, 2])

    def test_dedup_and_status(self):
        sch = PrefetchScheduler(self.store).start()
        try:
            self.assertTrue(sch.submit(self.m, 0))
            self.assertFalse(sch.submit(self.m, 0))  # 重复提交忽略
            self.assertTrue(sch.wait_all(self.m, timeout=10))
            status = sch.status(self.m)
            self.assertTrue(status.finished)
            self.assertEqual(status.pending, 0)
            self.assertEqual(status.done, 1)
            self.assertEqual(status.errors, [])
        finally:
            sch.shutdown()

    def test_submit_remaining_covers_all_missing(self):
        sch = PrefetchScheduler(self.store).start()
        try:
            n = sch.submit_remaining(self.m)
            self.assertEqual(n, len(self.m.blocks))
            self.assertTrue(sch.wait_all(self.m, timeout=10))
            self.assertTrue(self.store.is_complete(self.m))
            # 已完成后再提交：没有新任务
            self.assertEqual(sch.submit_remaining(self.m), 0)
        finally:
            sch.shutdown()

    def test_failure_recorded_and_resubmittable(self):
        sch = PrefetchScheduler(self.store).start()
        try:
            self.upstream.set_unavailable(True)
            sch.submit(self.m, 0)
            sch.submit(self.m, 1)
            self.assertTrue(sch.wait_all(self.m, timeout=10))
            status = sch.status(self.m)
            self.assertEqual(status.failed, 2)
            self.assertEqual(len(status.errors), 2)

            self.upstream.set_unavailable(False)
            self.assertEqual(sch.resubmit_failed(self.m), 2)
            self.assertTrue(sch.wait_all(self.m, timeout=10))
            self.assertEqual(sch.status(self.m).failed, 0)
            # 重试的两块已完成；其余块此前未入队，这里补齐整个版本
            self.assertEqual(sch.submit_remaining(self.m), len(self.m.blocks) - 2)
            self.assertTrue(sch.wait_all(self.m, timeout=10))
            self.assertTrue(self.store.is_complete(self.m))
        finally:
            sch.shutdown()

    def test_two_versions_interleaved(self):
        data2 = make_data(seed=22, size=BLOCK * 3)
        m2_manifest = self.publish("f", data2, "v2")
        self.store.save_manifest(m2_manifest)
        sch = PrefetchScheduler(self.store).start()
        try:
            sch.submit_remaining(self.m)
            sch.submit_remaining(m2_manifest)
            self.assertTrue(sch.wait_all(self.m, timeout=10))
            self.assertTrue(sch.wait_all(m2_manifest, timeout=10))
            self.assertTrue(self.store.is_complete(self.m))
            self.assertTrue(self.store.is_complete(m2_manifest))
        finally:
            sch.shutdown()

    def test_shutdown_stops_worker(self):
        sch = PrefetchScheduler(self.store).start()
        sch.shutdown()
        self.assertFalse(sch._thread and sch._thread.is_alive())

    def test_context_manager(self):
        with PrefetchScheduler(self.store) as sch:
            sch.submit_remaining(self.m)
            self.assertTrue(sch.wait_idle(timeout=10))
        self.assertTrue(self.store.is_complete(self.m))


if __name__ == "__main__":
    unittest.main()
