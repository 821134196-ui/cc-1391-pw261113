"""Reader：随机访问、版本钉住、离线读、文件式接口。"""

import io
import unittest

from pointwise import BlockState, LocalStore, Reader
from pointwise.exceptions import BlockMissing, UpstreamOffline
from pointwise.prefetch import PrefetchScheduler
from tests._base import BLOCK, TempRepoFixture, make_data


class ReaderTests(TempRepoFixture, unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.v1 = make_data(seed=1, size=BLOCK * 6 + 20)
        self.publish("doc", self.v1, "v1")
        self.store = self.make_store()

    def test_pread_across_block_boundaries(self):
        r = Reader.open(self.store, "doc")
        # 跨 3 个块的随机窗口
        start = BLOCK + 40
        length = BLOCK * 2 + 15
        self.assertEqual(r.pread(length, start), self.v1[start : start + length])
        # pread 不移动文件指针
        self.assertEqual(r.tell(), 0)

    def test_seek_read_filelike(self):
        r = Reader.open(self.store, "doc")
        r.seek(BLOCK * 2)
        chunk = r.read(300)
        self.assertEqual(chunk, self.v1[BLOCK * 2 : BLOCK * 2 + 300])
        self.assertEqual(r.tell(), BLOCK * 2 + 300)
        r.seek(-10, io.SEEK_END)
        self.assertEqual(r.read(), self.v1[-10:])
        # BufferedReader 包装后行为一致
        br = io.BufferedReader(Reader.open(self.store, "doc"))
        self.assertEqual(br.seek(123), 123)
        self.assertEqual(br.read(77), self.v1[123:200])
        br.close()
        r.close()

    def test_hot_blocks_only_then_background_fill(self):
        r = Reader.open(self.store, "doc")
        hot = (r.manifest.block_at(BLOCK * 5),)
        sch = r.prefetch(hot_indices=hot, background=True)
        self.assertEqual(r.block_state(hot[0]), BlockState.VERIFIED)
        # 其余块仍在 missing/下载途中
        self.assertIn(
            r.block_state(0), (BlockState.MISSING, BlockState.VERIFIED)
        )
        self.assertTrue(sch.wait_all(r.manifest, timeout=10))
        self.assertTrue(self.store.is_complete(r.manifest))
        self.assertEqual(r.read(-1), self.v1)
        sch.shutdown()
        r.close()

    def test_prefetch_background_false_fetches_all(self):
        r = Reader.open(self.store, "doc")
        result = r.prefetch(background=False)
        self.assertIsNone(result)
        self.assertTrue(self.store.is_complete(r.manifest))
        r.close()

    def test_version_pin_survives_new_publish_and_unpublish(self):
        old = Reader.open(self.store, "doc")  # 钉住 v1
        v2 = make_data(seed=2, size=BLOCK * 6 + 20)
        self.publish("doc", v2, "v2")
        new = Reader.open(self.store, "doc")  # 新读者拿 v2
        self.assertEqual(old.version, "v1")
        self.assertEqual(new.version, "v2")
        self.assertNotEqual(old.version_id, new.version_id)
        # 交替读取，内容绝不串版
        for _ in range(3):
            self.assertEqual(old.pread(len(self.v1), 0), self.v1)
            self.assertEqual(new.pread(len(v2), 0), v2)

        # 下线：已打开的旧读者不受影响
        self.upstream.unpublish("doc")
        old.prefetch(background=False)
        self.assertEqual(old.read(-1), self.v1)
        # 新打开且不允许离线 -> 明确失败
        with self.assertRaises(UpstreamOffline):
            Reader.open(self.store, "doc")
        # 按 version_id 精确离线重开同一版
        again = Reader.open(
            self.store, "doc", version_id=old.version_id
        )
        self.assertEqual(again.version, "v1")
        self.assertEqual(again.read(-1), self.v1)
        old.close()
        new.close()
        again.close()

    def test_offline_allow_cached_never_touches_upstream(self):
        r = Reader.open(self.store, "doc")
        r.prefetch(background=False)
        vid = r.version_id
        r.close()
        self.upstream.set_unavailable(True)
        # 离线模式不访问上游
        offline = Reader.open(
            self.store, "doc", allow_cached=True
        )
        self.assertEqual(offline.version_id, vid)
        self.assertEqual(offline.read(-1), self.v1)
        offline.close()

    def test_offline_missing_block_raises_block_missing(self):
        r = Reader.open(self.store, "doc")
        # 只读第 0 块，其余保持 missing
        r.pread(BLOCK, 0)
        self.upstream.set_unavailable(True)
        with self.assertRaises(BlockMissing):
            r.pread(BLOCK, BLOCK * 2)  # 缺块且上游不可达
        r.close()

    def test_pinned_version_protected_from_gc(self):
        r = Reader.open(self.store, "doc")
        m = r.manifest
        # GC 想清掉该文件，但读者持有 pin
        report = self.store.gc(keep_versions={"doc": []})
        self.assertEqual(report.removed_manifests, 0)
        self.assertIn(
            m.version_id,
            {x.version_id for x in self.store.local_versions("doc")},
        )
        r.close()
        self.store.gc(keep_versions={"doc": []})
        self.assertEqual(self.store.local_versions("doc"), [])

    def test_eof_and_zero_length(self):
        self.publish("empty", b"", "v1")
        r = Reader.open(self.store, "empty")
        self.assertEqual(len(r), 0)
        self.assertEqual(r.read(), b"")
        self.assertEqual(r.pread(10, 0), b"")
        r.close()

    def test_close_is_idempotent(self):
        r = Reader.open(self.store, "doc")
        r.close()
        r.close()
        with self.assertRaises(ValueError):
            r.read(1)


if __name__ == "__main__":
    unittest.main()
