"""真实 HTTP 上游端到端测试（loopback，标准库服务端）。

验证：
    - Range 请求驱动的按需取块与断点续传；
    - 带外发布新版本后，新旧读者版本隔离；
    - 下线 404 映射为 UpstreamOffline，缓存版本可离线重开；
    - 服务关停后，纯本地缓存仍可完整随机访问。
"""

import hashlib
import os
import tempfile
import unittest

from pointwise import BlockState, LocalStore, Reader
from pointwise.exceptions import UpstreamOffline
from pointwise.http_upstream import HttpUpstream, serve_http
from tests._base import BLOCK


def make_data(seed, size):
    return bytes((seed * 7 + i * 251 + (i // 256)) % 256 for i in range(size))


class HttpUpstreamTests(unittest.TestCase):
    def setUp(self):
        self._pub = tempfile.TemporaryDirectory()
        self._cache = tempfile.TemporaryDirectory()
        self.pub_root = self._pub.name
        self.cache_root = self._cache.name
        self.data_v1 = make_data(1, BLOCK * 5 + 40)
        self.data_v2 = make_data(2, BLOCK * 5 + 40)

    def tearDown(self):
        self._pub.cleanup()
        self._cache.cleanup()

    def test_full_lifecycle_over_http(self):
        with serve_http(self.pub_root, block_size=BLOCK) as (base, publish, unpublish):
            publish("a.bin", self.data_v1, "v1")
            # 客户端切块大小必须与发布端一致（真实系统中由清单协商）
            upstream = HttpUpstream(base, block_size=BLOCK)
            store = LocalStore(self.cache_root, upstream)

            # 按需读：只应产生一次 Range 请求
            r = Reader.open(store, "a.bin")
            pos = BLOCK * 2 + 10
            self.assertEqual(r.pread(55, pos), self.data_v1[pos : pos + 55])
            self.assertEqual(upstream.stats["open_block"], 1)

            # 后台补齐后全量一致
            sch = r.prefetch(hot_indices=(r.manifest.block_at(pos),))
            self.assertTrue(sch.wait_all(r.manifest, timeout=15))
            self.assertTrue(store.is_complete(r.manifest))
            self.assertEqual(r.read(-1), self.data_v1)
            sch.shutdown()
            vid_v1 = r.version_id

            # 新版本发布 -> 新旧读者隔离
            publish("a.bin", self.data_v2, "v2")
            r2 = Reader.open(store, "a.bin")
            self.assertEqual(r2.version, "v2")
            self.assertEqual(r.pread(len(self.data_v1), 0), self.data_v1)
            self.assertEqual(r2.pread(len(self.data_v2), 0), self.data_v2)
            r2.close()

            # 下线 -> 404 映射离线异常；旧读者与离线重开都不受影响
            unpublish("a.bin")
            with self.assertRaises(UpstreamOffline):
                Reader.open(store, "a.bin")
            r.seek(0)
            self.assertEqual(r.read(-1), self.data_v1)
            offline = Reader.open(store, "a.bin", version_id=vid_v1)
            self.assertEqual(offline.read(-1), self.data_v1)
            offline.close()
            r.close()

    def test_range_resume_after_partial_on_disk(self):
        with serve_http(self.pub_root, block_size=BLOCK) as (base, publish, _):
            publish("b.bin", self.data_v1, "v1")
            upstream = HttpUpstream(base, block_size=BLOCK)
            store = LocalStore(self.cache_root, upstream)
            m = store.resolve("b.bin")
            # 手工伪造一个 partial：前 60 字节与真实内容一致
            info = m.blocks[1]
            d = store._partial_dir(info.sha256)
            os.makedirs(d, exist_ok=True)
            partial = os.path.join(d, f"{info.sha256}.1.fake.part")
            with open(partial, "wb") as f:
                f.write(self.data_v1[info.offset : info.offset + 60])
            # ensure 应发 Range: bytes=(offset+60)- 续传并校验通过
            path = store.ensure_block(m, 1)
            with open(path, "rb") as f:
                digest = hashlib.sha256(f.read()).hexdigest()
            self.assertEqual(digest, info.sha256)
            self.assertEqual(store.block_state(m, 1), BlockState.VERIFIED)

    def test_cache_works_after_server_gone(self):
        with serve_http(self.pub_root, block_size=BLOCK) as (base, publish, _):
            publish("c.bin", self.data_v1, "v1")
            store = LocalStore(self.cache_root, HttpUpstream(base))
            r = Reader.open(store, "c.bin")
            r.prefetch(background=False)
            vid = r.version_id
            r.close()
        # 服务已关闭：指向不可达端口重建 store，纯本地恢复 + 离线读
        dead = HttpUpstream("http://127.0.0.1:1", block_size=BLOCK, timeout=1)
        store2 = LocalStore(self.cache_root, dead)
        report = store2.last_recovery
        self.assertEqual(report.verified, len(store2.local_versions("c.bin")[0].blocks))
        r2 = Reader.open(store2, "c.bin", version_id=vid)
        self.assertEqual(r2.read(-1), self.data_v1)
        # 随机跳读仍然正确
        self.assertEqual(
            r2.pread(123, BLOCK + 7),
            self.data_v1[BLOCK + 7 : BLOCK + 7 + 123],
        )
        r2.close()


if __name__ == "__main__":
    unittest.main()
