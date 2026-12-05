"""LocalStore 基础行为：取块、去重、并发合并、GC。"""

import hashlib
import threading
import unittest

from pointwise import BlockState, LocalStore
from pointwise.exceptions import UpstreamError
from tests._base import BLOCK, TempRepoFixture, make_data


class StoreBasicTests(TempRepoFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.data = make_data(seed=3, size=BLOCK * 5 + 17)
        self.manifest = self.publish("f.bin", self.data, "v1")

    def test_ensure_block_writes_verified_content_addressed(self):
        store = self.make_store()
        m = store.resolve("f.bin")
        path = store.ensure_block(m, 2)
        info = m.blocks[2]
        self.assertTrue(path.endswith(info.sha256))
        with open(path, "rb") as f:
            self.assertEqual(
                hashlib.sha256(f.read()).hexdigest(), info.sha256
            )
        self.assertEqual(store.block_state(m, 2), BlockState.VERIFIED)
        # 再次 ensure 直接命中，不发新请求
        before = self.upstream.stats["open_block"]
        store.ensure_block(m, 2)
        self.assertEqual(self.upstream.stats["open_block"], before)

    def test_missing_and_complete(self):
        store = self.make_store()
        m = store.resolve("f.bin")
        self.assertEqual(
            store.snapshot_states(m), [BlockState.MISSING] * len(m.blocks)
        )
        self.assertFalse(store.is_complete(m))
        store.fetch_all(m)
        self.assertTrue(store.is_complete(m))
        self.assertEqual(
            store.snapshot_states(m), [BlockState.VERIFIED] * len(m.blocks)
        )

    def test_concurrent_ensure_merged(self):
        store = self.make_store()
        m = store.resolve("f.bin")
        errors = []

        def worker():
            try:
                store.ensure_block(m, 1)
            except BaseException as exc:  # pragma: no cover - 失败路径
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        # 12 个并发请求只能产生一次上游取块
        self.assertEqual(self.upstream.stats["open_block"], 1)

    def test_content_dedup_across_versions(self):
        # 内容相同的两个版本共享 verified 块
        same = bytes(self.data)
        m2 = self.publish("f.bin", same, "v2")
        store = self.make_store()
        m1 = store.resolve("f.bin", "v1")
        store.fetch_all(m1)
        store.save_manifest(m2)
        # v2 零下载即完整（同一批内容哈希）
        self.assertTrue(store.is_complete(m2))
        self.assertEqual(self.upstream.stats["open_block"], len(m1.blocks))

    def test_fetch_all_failures_leave_partial(self):
        self.upstream.fail_after_bytes = 50
        store = self.make_store()
        m = store.resolve("f.bin")
        failures = store.fetch_all(m, fail_fast=False)
        self.assertTrue(failures)
        self.assertTrue(all(isinstance(e, UpstreamError) for _, e in failures))
        # 每个失败的块（长度超过断流阈值）都留下了 partial
        for i, _exc in failures:
            self.assertEqual(store.block_state(m, i), BlockState.PARTIAL)
        # 比阈值短的末块不受断流影响，可以正常完成
        short_tail = [
            i for i, b in enumerate(m.blocks) if b.length <= 50
        ]
        for i in short_tail:
            self.assertEqual(store.block_state(m, i), BlockState.VERIFIED)

    def test_gc_removes_orphan_and_old_versions(self):
        store = self.make_store()
        m1 = store.resolve("f.bin", "v1")
        store.fetch_all(m1)
        # 发布 v2 并缓存（内容不同 -> 新块）
        data2 = make_data(seed=99, size=BLOCK * 2)
        m2 = self.publish("f.bin", data2, "v2")
        store.save_manifest(m2)
        store.fetch_all(m2)

        report = store.gc(keep_versions={"f.bin": [m2.version_id]})
        self.assertEqual(report.removed_manifests, 1)
        # v1 的块全部成为孤儿被清，v2 块保留
        self.assertTrue(report.removed_verified >= len(m1.blocks))
        remaining = store.local_versions("f.bin")
        self.assertEqual([m.version_id for m in remaining], [m2.version_id])

    def test_gc_respects_pinned_versions(self):
        store = self.make_store()
        m1 = store.resolve("f.bin", "v1")
        store.fetch_all(m1)
        store.pin(m1)
        try:
            report = store.gc(keep_versions={"f.bin": []})  # 想全删
            self.assertEqual(report.removed_manifests, 0)  # 被 pin 拦住
            self.assertTrue(store.is_complete(m1))
        finally:
            store.unpin(m1)
        # 解 pin 后 GC 生效
        report = store.gc(keep_versions={"f.bin": []})
        self.assertEqual(report.removed_manifests, 1)


if __name__ == "__main__":
    unittest.main()
