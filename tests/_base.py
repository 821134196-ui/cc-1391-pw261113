"""测试公共夹具。"""

import tempfile

from pointwise import SimUpstream

# 小切块，让几十个块的文件在测试里依然轻量。
BLOCK = 128


def make_data(seed: int, size: int) -> bytes:
    # 步长 251（与 256 互质）并混入位置高位，保证不同块内容不同，
    # 避免内容寻址天然去重干扰测试断言语义。
    return bytes((seed * 7 + i * 251 + (i // 256)) % 256 for i in range(size))


class TempRepoFixture:
    """每个测试一个独立上游 + 独立缓存目录。"""

    def setUp(self):  # noqa: N802 - unittest 命名
        self._tmp = tempfile.TemporaryDirectory()
        self.root = self._tmp.name
        self.upstream = SimUpstream(block_size=BLOCK)

    def tearDown(self):  # noqa: N802
        self._tmp.cleanup()

    def make_store(self, **kw):
        from pointwise import LocalStore

        return LocalStore(self.root, self.upstream, **kw)

    def publish(self, name, data, version):
        self.upstream.reset_stats()
        return self.upstream.publish(name, data, version)
