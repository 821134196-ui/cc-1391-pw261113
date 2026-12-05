"""两种补齐策略的对比与版本隔离验证。

策略 A（eager）：打开即 ``fetch_all``，先做本地完整副本；
策略 B（lazy）：先同步拿热点块，其余块后台补齐。

对每种策略分别验证：
    1. 上游发布新版时，新旧读者各读各的版本，绝不串版；
    2. 上游下线时，已打开的读者仍能读完自己的版本；
    3. 首次读延迟与上游流量符合策略预期。
"""

import time
import unittest

from pointwise import BlockState, LocalStore, Reader
from pointwise.exceptions import UpstreamOffline
from pointwise.prefetch import PrefetchScheduler
from tests._base import BLOCK, TempRepoFixture, make_data


def open_eager(store, name, version=None):
    """策略 A：先补齐整个版本再把读者交出去。"""
    r = Reader.open(store, name, version)
    r.prefetch(background=False)
    return r


def open_lazy(store, name, version=None, hot_block=0):
    """策略 B：只同步拿热点块，后台补齐其余块。"""
    r = Reader.open(store, name, version)
    scheduler = r.prefetch(hot_indices=(hot_block,), background=True)
    return r, scheduler


class StrategyComparisonTests(TempRepoFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.nblocks = 8
        self.v1 = make_data(seed=5, size=BLOCK * self.nblocks)
        self.v2 = make_data(seed=6, size=BLOCK * self.nblocks)
        self.publish("data", self.v1, "v1")

    # ------------------------------------------------------------------ #
    # 两种策略各自的不串版保证（参数化）
    # ------------------------------------------------------------------ #
    def _assert_no_cross_version(self, strategy: str):
        store = self.make_store()
        if strategy == "eager":
            old = open_eager(store, "data")
            # eager 打开时全量流量已经付出
            self.assertEqual(
                self.upstream.stats["open_block"], self.nblocks
            )
        else:
            t0 = time.monotonic()
            old, sched = open_lazy(store, "data", hot_block=2)
            lazy_open_ms = (time.monotonic() - t0) * 1000
            # lazy 打开只取了一个热点块
            self.assertEqual(self.upstream.stats["open_block"], 1)
            self.assertLess(lazy_open_ms, 5000)
            self.assertEqual(old.block_state(2), BlockState.VERIFIED)
            self.assertEqual(old.block_state(0), BlockState.MISSING)

        # 上游发布 v2
        self.publish("data", self.v2, "v2")

        if strategy == "eager":
            new = open_eager(store, "data")
        else:
            new, new_sched = open_lazy(store, "data", hot_block=0)

        self.assertEqual(old.version, "v1")
        self.assertEqual(new.version, "v2")

        # 关键断言：在两个读者间反复随机跳读，内容必须严格各属其版
        for pos in (0, BLOCK - 1, BLOCK, BLOCK * 3 + 9, len(self.v1) - 5):
            length = min(37, len(self.v1) - pos)
            self.assertEqual(old.pread(length, pos), self.v1[pos : pos + length])
            self.assertEqual(new.pread(length, pos), self.v2[pos : pos + length])

        # 等后台补齐结束后做全量比对
        if strategy == "lazy":
            self.assertTrue(sched.wait_all(old.manifest, timeout=10))
            self.assertTrue(new_sched.wait_all(new.manifest, timeout=10))
        self.assertEqual(old.read(-1), self.v1)
        self.assertEqual(new.read(-1), self.v2)

        # 两个版本在同一仓库里并存
        cached = {m.version for m in store.local_versions("data")}
        self.assertEqual(cached, {"v1", "v2"})
        old.close()
        new.close()

    def test_eager_no_cross_version(self):
        self._assert_no_cross_version("eager")

    def test_lazy_no_cross_version(self):
        self._assert_no_cross_version("lazy")

    # ------------------------------------------------------------------ #
    # 上游下线：两种策略的旧读者都要读完同一版
    # ------------------------------------------------------------------ #
    def _assert_survives_unpublish(self, strategy: str):
        store = self.make_store()
        if strategy == "eager":
            old = open_eager(store, "data")
        else:
            old, sched = open_lazy(store, "data")
            self.assertTrue(sched.wait_all(old.manifest, timeout=10))
            sched.shutdown()

        self.upstream.unpublish("data")
        # 已打开读者：完整副本/已补齐，离线照常全量读
        self.assertEqual(old.read(-1), self.v1)
        with self.assertRaises(UpstreamOffline):
            Reader.open(store, "data")
        # 按指纹离线重开
        again = Reader.open(store, "data", version_id=old.version_id)
        self.assertEqual(again.read(-1), self.v1)
        old.close()
        again.close()

    def test_eager_survives_unpublish(self):
        self._assert_survives_unpublish("eager")

    def test_lazy_survives_unpublish(self):
        self._assert_survives_unpublish("lazy")

    # ------------------------------------------------------------------ #
    # 流量与首读延迟的直接对比
    # ------------------------------------------------------------------ #
    def test_eager_vs_lazy_traffic_and_first_read(self):
        self.upstream.latency = 0.01  # 每次取块 10ms RTT，放大策略差异

        # eager：首读之前必须拉完全部块
        store1 = LocalStore(
            self.root + "_eager", self.upstream, auto_recover=False
        )
        self.upstream.reset_stats()
        t0 = time.monotonic()
        r_eager = open_eager(store1, "data")
        eager_ready = time.monotonic() - t0
        eager_calls = self.upstream.stats["open_block"]
        r_eager.close()

        # lazy：只拉热点块即可返回首读数据
        self.upstream.reset_stats()
        t0 = time.monotonic()
        r_lazy, sched = open_lazy(store1, "data", hot_block=0)
        first = r_lazy.pread(BLOCK, 0)
        lazy_first_read = time.monotonic() - t0
        lazy_calls_at_first_read = self.upstream.stats["open_block"]
        self.assertEqual(first, self.v1[:BLOCK])

        self.assertLess(lazy_calls_at_first_read, eager_calls)
        self.assertLess(lazy_first_read, eager_ready)
        self.assertTrue(sched.wait_all(r_lazy.manifest, timeout=10))
        self.assertEqual(r_lazy.read(-1), self.v1)
        sched.shutdown()
        r_lazy.close()

    def test_lazy_resubmit_failed_after_upstream_recovery(self):
        store = self.make_store()
        r, sched = open_lazy(store, "data", hot_block=0)
        self.upstream.set_unavailable(True)
        # 让剩余块全部失败
        for i in range(1, self.nblocks):
            sched.submit(r.manifest, i)
        self.assertTrue(sched.wait_all(r.manifest, timeout=10))
        status = sched.status(r.manifest)
        self.assertEqual(status.failed, self.nblocks - 1)
        # 上游恢复后重新排队，partial 块续传直至完整
        self.upstream.set_unavailable(False)
        n = sched.resubmit_failed(r.manifest)
        self.assertEqual(n, self.nblocks - 1)
        self.assertTrue(sched.wait_all(r.manifest, timeout=10))
        self.assertTrue(store.is_complete(r.manifest))
        self.assertEqual(r.read(-1), self.v1)
        sched.shutdown()
        r.close()


if __name__ == "__main__":
    unittest.main()
