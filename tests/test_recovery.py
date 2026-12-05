"""崩溃恢复：verified / partial / invalid / orphan / missing 五态区分。

覆盖两类“崩溃”：
    1. 同进程内模拟：下载中途上游断连，partial 留在磁盘；
    2. 新进程视角：重新构造 LocalStore 触发 recover() 扫描盘点，
       验证状态识别与断点续传。
"""

import os
import unittest

from pointwise import BlockState, LocalStore
from pointwise.exceptions import BlockCorrupted, UpstreamUnavailable
from pointwise.manifest import BlockInfo, Manifest
from tests._base import BLOCK, TempRepoFixture, make_data


class RecoveryTests(TempRepoFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.data = make_data(seed=7, size=BLOCK * 4 + 33)
        self.manifest = self.publish("f", self.data, "v1")

    def test_partial_preserved_and_resumed_after_reopen(self):
        self.upstream.fail_after_bytes = 50
        store = self.make_store()
        m = store.resolve("f")
        with self.assertRaises(UpstreamUnavailable):
            store.ensure_block(m, 0)
        self.assertEqual(store.block_state(m, 0), BlockState.PARTIAL)
        partial_path = store._find_partial(m.blocks[0].sha256)
        self.assertEqual(os.path.getsize(partial_path), 50)

        # “进程重启”：新 store 扫描恢复
        store2 = self.make_store()
        report = store2.last_recovery
        self.assertEqual(report.partial, 1)
        self.assertEqual(report.verified, 0)
        # missing 统计所有非 verified 块（含那个 partial）：共 5 个
        self.assertEqual(report.missing[("f", m.version_id)], len(m.blocks))
        self.assertEqual(store2.block_state(m, 0), BlockState.PARTIAL)

        # 上游恢复 -> 从第 50 字节续传，只发一次 Range
        self.upstream.fail_after_bytes = None
        before = self.upstream.stats["open_block"]
        path = store2.ensure_block(m, 0)
        self.assertEqual(self.upstream.stats["open_block"], before + 1)
        self.assertEqual(store2.block_state(m, 0), BlockState.VERIFIED)
        with open(path, "rb") as f:
            self.assertEqual(f.read(), self.data[:BLOCK])
        # 续传完成后 partial 被清理
        self.assertIsNone(store2._find_partial(m.blocks[0].sha256))

    def test_zero_byte_partial_is_discarded(self):
        store = self.make_store()
        m = store.resolve("f")
        sha = m.blocks[0].sha256
        d = store._partial_dir(sha)
        os.makedirs(d, exist_ok=True)
        zero = os.path.join(d, f"{sha}.1.deadbeef.part")
        open(zero, "wb").close()
        report = self.make_store().last_recovery
        self.assertEqual(report.stale_partial, 1)
        self.assertFalse(os.path.exists(zero))

    def test_oversize_partial_quarantined_as_invalid(self):
        store = self.make_store()
        m = store.resolve("f")
        sha = m.blocks[0].sha256
        d = store._partial_dir(sha)
        os.makedirs(d, exist_ok=True)
        bad = os.path.join(d, f"{sha}.1.deadbeef.part")
        with open(bad, "wb") as f:
            f.write(b"z" * (m.blocks[0].length + 10))
        report = self.make_store().last_recovery
        self.assertEqual(report.invalid, 1)
        self.assertFalse(os.path.exists(bad))
        quarantined = store._find_invalid(sha)
        self.assertIsNotNone(quarantined)
        self.assertIn("oversize", quarantined)

    def test_hash_mismatch_quarantined_as_invalid(self):
        store = self.make_store()
        m = store.resolve("f")
        # 构造哈希不符的块描述，走 _download 的校验失败分支
        bad_sha = "bb" * 32
        fake_info = BlockInfo(0, 0, m.blocks[0].length, bad_sha)
        fake = Manifest(
            "f", "v1", m.version_id, BLOCK, m.size,
            (fake_info,) + tuple(m.blocks[1:]),
        )
        d = store._partial_dir(bad_sha)
        os.makedirs(d, exist_ok=True)
        partial = os.path.join(d, f"{bad_sha}.1.abc.part")
        with open(partial, "wb") as f:
            f.write(b"q" * m.blocks[0].length)
        with self.assertRaises(BlockCorrupted):
            store._download(fake, fake_info)
        self.assertEqual(store.block_state(fake, 0), BlockState.INVALID)
        # invalid 在恢复期被识别且计数
        report = self.make_store().last_recovery
        self.assertEqual(report.invalid, 1)

    def test_orphan_blocks_reported_then_gced(self):
        store = self.make_store()
        m = store.resolve("f")
        store.ensure_block(m, 0)
        # 手工塞一个没有任何 manifest 引用的 verified 块
        orphan_sha = "cc" * 32
        d = os.path.join(self.root, "blocks", "verified", orphan_sha[:2])
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, orphan_sha), "wb") as f:
            f.write(b"orphan")
        report = self.make_store().last_recovery
        self.assertEqual(report.orphan_blocks, 1)
        gc_report = store.gc()
        self.assertEqual(gc_report.removed_verified, 1)
        self.assertFalse(
            os.path.exists(os.path.join(d, orphan_sha))
        )

    def test_stale_partial_without_manifest_removed(self):
        store = self.make_store()
        m = store.resolve("f")
        sha = m.blocks[0].sha256
        # 写一个属于“别的哈希”的 partial，仓库里没有任何清单引用它
        alien = "dd" * 32
        d = store._partial_dir(alien)
        os.makedirs(d, exist_ok=True)
        p = os.path.join(d, f"{alien}.1.abc.part")
        with open(p, "wb") as f:
            f.write(b"x" * 10)
        report = self.make_store().last_recovery
        self.assertEqual(report.stale_partial, 1)
        self.assertFalse(os.path.exists(p))

    def test_repeated_reopen_is_stable(self):
        store = self.make_store()
        m = store.resolve("f")
        store.fetch_all(m)
        r1 = self.make_store().last_recovery
        r2 = self.make_store().last_recovery
        self.assertEqual(
            (r1.verified, r1.partial, r1.invalid, r1.orphan_blocks),
            (r2.verified, r2.partial, r2.invalid, r2.orphan_blocks),
        )
        self.assertEqual(r1.verified, len(m.blocks))
        self.assertEqual(r1.missing, {})


if __name__ == "__main__":
    unittest.main()
