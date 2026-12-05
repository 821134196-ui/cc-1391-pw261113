"""钉住版本的可随机访问读者。

:class:`Reader` 在打开瞬间通过 :class:`LocalStore` 解析出一份不可变
manifest，并对该版本做 pin。此后：

    - 上游发布新版：读者仍持有旧 manifest，读到的永远是旧内容；
    - 上游下线文件：已 verified 的块照常读；缺块时只要本地留有清单，
      仍可尝试读，补齐失败才抛 :class:`BlockMissing`；
    - ``close`` 之前 GC 不会回收这个版本的任何块。

读路径只依赖本地块文件，``pread`` 每次调用独立定位、可多线程并发。
"""

from __future__ import annotations

import io
import os
from typing import List, Optional

from .exceptions import BlockMissing, UpstreamError
from .manifest import Manifest
from .prefetch import PrefetchScheduler
from .store import BlockState, LocalStore


class Reader(io.RawIOBase):
    """文件式随机访问读者（裸二进制层，可再包 ``io.BufferedReader``）。"""

    def __init__(
        self,
        store: LocalStore,
        manifest: Manifest,
        scheduler: Optional[PrefetchScheduler] = None,
    ):
        self._store = store
        self._manifest = manifest
        self._scheduler = scheduler
        self._pos = 0
        self._closed = False
        store.pin(manifest)

    # ------------------------------------------------------------------ #
    # 构造入口
    # ------------------------------------------------------------------ #
    @classmethod
    def open(
        cls,
        store: LocalStore,
        name: str,
        version: Optional[str] = None,
        *,
        version_id: Optional[str] = None,
        allow_cached: bool = False,
        scheduler: Optional[PrefetchScheduler] = None,
    ) -> "Reader":
        """解析版本、钉住清单并返回读者。

        :param version_id: 按内容指纹精确打开本地某一版（离线重开同一版
            的首选方式），优先级高于 ``version``。
        :param allow_cached: 只查本地、不访问上游（离线打开）。
        """
        if version_id is not None:
            manifest = store.resolve_version_id(name, version_id)
        else:
            manifest = store.resolve(name, version, allow_cached=allow_cached)
        return cls(store, manifest, scheduler=scheduler)

    # ------------------------------------------------------------------ #
    # 元信息
    # ------------------------------------------------------------------ #
    @property
    def manifest(self) -> Manifest:
        return self._manifest

    @property
    def version_id(self) -> str:
        return self._manifest.version_id

    @property
    def version(self) -> str:
        return self._manifest.version

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def __len__(self) -> int:
        return self._manifest.size

    # ------------------------------------------------------------------ #
    # 随机访问
    # ------------------------------------------------------------------ #
    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        self._check_open()
        if whence == os.SEEK_SET:
            pos = offset
        elif whence == os.SEEK_CUR:
            pos = self._pos + offset
        elif whence == os.SEEK_END:
            pos = self._manifest.size + offset
        else:
            raise ValueError(f"非法 whence: {whence}")
        if pos < 0:
            raise ValueError("seek 位置不能为负")
        self._pos = pos
        return pos

    def tell(self) -> int:
        return self._pos

    def readinto(self, b) -> int:
        self._check_open()
        if self._pos >= self._manifest.size:
            return 0
        data = self.pread(b, self._pos)
        self._pos += len(data)
        return len(data)

    def pread(self, size_or_buf, offset: int) -> bytes:
        """从绝对偏移 ``offset`` 读取，不改变文件指针。

        第一个参数可传整数（最多读这么多字节）或可写缓冲区。
        跨越块边界时自动逐块拼接；缺块同步触发按需补齐。
        """
        self._check_open()
        if isinstance(size_or_buf, int):
            want = size_or_buf
            into = None
        else:
            into = size_or_buf
            want = len(into)

        m = self._manifest
        if offset >= m.size:
            return b""
        end = min(m.size, offset + want)
        parts: List[bytes] = []
        pos = offset
        while pos < end:
            idx = m.block_at(pos)
            info = m.blocks[idx]
            try:
                path = self._store.ensure_block(m, idx)
            except UpstreamError as exc:
                raise BlockMissing(
                    f"块 {idx} 本地缺失且无法从上游补齐（版本 "
                    f"{m.version_id[:12]}…）: {exc}"
                ) from exc
            inner = pos - info.offset
            take = min(end - pos, info.length - inner)
            with open(path, "rb") as f:
                f.seek(inner)
                parts.append(f.read(take))
            pos += take
        data = b"".join(parts)
        if into is not None:
            into[: len(data)] = data
            return data
        return data

    def read(self, size: int = -1) -> bytes:
        self._check_open()
        if size is None or size < 0:
            size = self._manifest.size - self._pos
        data = self.pread(size, self._pos)
        self._pos += len(data)
        return data

    def readall(self) -> bytes:
        return self.read(-1)

    # ------------------------------------------------------------------ #
    # 状态与后台补齐
    # ------------------------------------------------------------------ #
    def block_state(self, index: int) -> BlockState:
        return self._store.block_state(self._manifest, index)

    def states(self) -> List[BlockState]:
        return self._store.snapshot_states(self._manifest)

    def prefetch(self, hot_indices=(), background: bool = True) -> Optional[PrefetchScheduler]:
        """安排补齐。

        - ``background=False``：同步补齐所有缺失块（等价于本地完整副本策略）；
        - ``background=True``：热点块先同步拿到，其余交给后台调度器。
          若构造读者时没带调度器，则当场创建并启动一个。
        """
        m = self._manifest
        hot = [
            i for i in hot_indices
            if self._store.block_state(m, i) is not BlockState.VERIFIED
        ]
        self._store.fetch_hot(m, hot)
        if not background:
            self._store.fetch_all(m)
            return None
        if self._scheduler is None:
            self._scheduler = PrefetchScheduler(self._store).start()
        self._scheduler.submit_remaining(m, hot_indices=hot_indices)
        return self._scheduler

    def wait_prefetched(self, timeout: Optional[float] = None) -> bool:
        if self._scheduler is None:
            return self._store.is_complete(self._manifest)
        return self._scheduler.wait_all(self._manifest, timeout)

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    def _check_open(self) -> None:
        if self._closed:
            raise ValueError("Reader 已关闭")

    def close(self) -> None:
        if self._closed:
            return
        self._store.unpin(self._manifest)
        self._closed = True
        super().close()

    def __enter__(self) -> "Reader":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def __repr__(self) -> str:
        m = self._manifest
        return (
            f"Reader(name={m.name!r}, version={m.version!r}, "
            f"version_id={m.version_id[:12]}…, size={m.size}, "
            f"closed={self._closed})"
        )
