"""上游接口与进程内模拟实现。

真实世界的上游（对象存储 / HTTP 文件服务）在这里被抽象成两个操作：

    - ``head(name, version=None)``：解析版本，返回不可变 manifest
    - ``open_block(manifest, index, offset=0)``：从块内 ``offset`` 起
      返回一个二进制流（即 HTTP Range 的语义）

:class:`SimUpstream` 是一个纯内存的模拟实现，支持：
    - 发布新版本（旧版本默认保留，模拟不可变对象存储）
    - 下线文件（所有版本一起失效）
    - 整体不可用（服务重启 / 网络分区）
    - 注入每块延迟、读取到一半断流（用来制造 partial 块）
    - 请求计数，供两种补齐策略做对比
"""

from __future__ import annotations

import io
import threading
import time
from dataclasses import dataclass
from typing import Dict, List, Optional

from .exceptions import UpstreamOffline, UpstreamUnavailable, VersionNotFound
from .manifest import DEFAULT_BLOCK_SIZE, Manifest, build_manifest


class Upstream:
    """上游抽象基类。"""

    def head(self, name: str, version: Optional[str] = None) -> Manifest:
        """返回文件某版本的 manifest；``version=None`` 表示最新版。"""
        raise NotImplementedError

    def open_block(
        self, manifest: Manifest, index: int, offset: int = 0
    ) -> "io.BufferedIOBase":
        """打开块内 ``offset`` 处的只读字节流。"""
        raise NotImplementedError

    # ---- 下面两个方法只对支持它的上游有意义（模拟/本地发布用） ----
    def publish(self, name: str, data: bytes, version: str) -> Manifest:
        raise NotImplementedError

    def unpublish(self, name: str) -> None:
        raise NotImplementedError


class _BlockStream(io.RawIOBase):
    """对内存块做受限读取的流，可在读取到指定字节后断流。"""

    def __init__(
        self,
        upstream: "SimUpstream",
        manifest: Manifest,
        index: int,
        offset: int,
        fail_after: Optional[int],
    ):
        super().__init__()
        self._up = upstream
        self._manifest = manifest
        self._index = index
        self._pos = offset
        self._fail_after = fail_after
        self._served = 0
        self._broken = False

    def readable(self) -> bool:
        return True

    def readinto(self, b):
        if self._broken:
            raise UpstreamUnavailable("模拟上游连接已中断")
        self._up._check_serving(self._manifest.name)
        info = self._manifest.blocks[self._index]
        if self._pos >= info.length:
            return 0
        if self._fail_after is not None and self._served >= self._fail_after:
            # 连接已在第 fail_after 字节处被掐断
            self._broken = True
            self.close()
            raise UpstreamUnavailable("模拟上游在传输中途断连")
        end = min(info.length, self._pos + len(b))
        if self._fail_after is not None:
            # 本次最多只能交付到“断流点”为止
            end = min(end, self._pos + (self._fail_after - self._served))
        block = self._up._block_bytes(self._manifest, self._index)
        n = end - self._pos
        b[:n] = block[self._pos : end]
        self._pos += n
        self._served += n
        self._up.stats["bytes"] += n
        if (
            self._fail_after is not None
            and self._served >= self._fail_after
            and self._pos < info.length
        ):
            # 交付到达断流点且块未读完：标记断开，下次 readinto 抛错
            self._broken = True
            self.close()
        return n


@dataclass
class _VersionRecord:
    manifest: Manifest
    data: bytes


class SimUpstream(Upstream):
    """进程内模拟上游，线程安全。"""

    def __init__(
        self,
        block_size: int = DEFAULT_BLOCK_SIZE,
        latency: float = 0.0,
        fail_after_bytes: Optional[int] = None,
    ):
        """
        :param block_size: 新发布文件的切块大小。
        :param latency: 每次 open_block 前注入的秒级延迟（模拟 RTT）。
        :param fail_after_bytes: 若设置，每个块流读到这么多字节后断连，
            用于确定性地制造 partial 块；``None`` 表示不断流。
        """
        self._lock = threading.RLock()
        self._files: Dict[str, List[_VersionRecord]] = {}
        self._unavailable = False
        self.block_size = block_size
        self.latency = latency
        self.fail_after_bytes = fail_after_bytes
        # 简单的调用统计，对比 eager / lazy 时直接读这里。
        self.stats: Dict[str, int] = {"head": 0, "open_block": 0, "bytes": 0}

    # ------------------------------------------------------------------ #
    # 发布管理
    # ------------------------------------------------------------------ #
    def publish(self, name: str, data: bytes, version: str) -> Manifest:
        """发布（或覆盖同名同版本标签的）一个不可变版本。"""
        manifest = build_manifest(name, version, data, self.block_size)
        with self._lock:
            records = self._files.setdefault(name, [])
            for i, rec in enumerate(records):
                if rec.manifest.version == version:
                    records[i] = _VersionRecord(manifest, bytes(data))
                    break
            else:
                records.append(_VersionRecord(manifest, bytes(data)))
        return manifest

    def unpublish(self, name: str) -> None:
        """下线整个文件（所有版本都不再可访问）。"""
        with self._lock:
            self._files.pop(name, None)

    def set_unavailable(self, flag: bool) -> None:
        """模拟上游整体宕机 / 恢复。"""
        with self._lock:
            self._unavailable = flag

    def versions(self, name: str) -> List[str]:
        with self._lock:
            return [r.manifest.version for r in self._files.get(name, [])]

    def reset_stats(self) -> None:
        with self._lock:
            self.stats = {"head": 0, "open_block": 0, "bytes": 0}

    # ------------------------------------------------------------------ #
    # Upstream 接口
    # ------------------------------------------------------------------ #
    def head(self, name: str, version: Optional[str] = None) -> Manifest:
        with self._lock:
            self.stats["head"] += 1
            self._check_serving(name)
            records = self._files.get(name)
            if not records:
                raise VersionNotFound(f"上游没有文件 {name!r}")
            if version is None:
                return records[-1].manifest
            for rec in records:
                if rec.manifest.version == version:
                    return rec.manifest
            raise VersionNotFound(f"文件 {name!r} 不存在版本 {version!r}")

    def open_block(
        self, manifest: Manifest, index: int, offset: int = 0
    ) -> io.BufferedIOBase:
        with self._lock:
            self.stats["open_block"] += 1
            self._check_serving(manifest.name)
            records = self._files.get(manifest.name)
            if records is None or not any(
                r.manifest.version_id == manifest.version_id for r in records
            ):
                raise UpstreamOffline(
                    f"文件 {manifest.name!r} 已下线，无法补齐版本 {manifest.version_id[:12]}"
                )
            info = manifest.blocks[index]
            if not 0 <= offset <= info.length:
                raise ValueError(f"块内偏移越界: {offset} / {info.length}")
        if self.latency:
            time.sleep(self.latency)
        # 故意不包 BufferedReader：BufferedReader 的预读会把断流异常
        # 吞成 EOF，裸 RawIOBase 能把“传输中途断连”原样传给 LocalStore。
        return _BlockStream(self, manifest, index, offset, self.fail_after_bytes)

    # ------------------------------------------------------------------ #
    # 内部
    # ------------------------------------------------------------------ #
    def _check_serving(self, name: str) -> None:
        if self._unavailable:
            raise UpstreamUnavailable("模拟上游当前不可用")
        if name not in self._files:
            raise UpstreamOffline(f"文件 {name!r} 已在上游下线")

    def _block_bytes(self, manifest: Manifest, index: int) -> bytes:
        """供 _BlockStream 取原始块字节。"""
        records = self._files[manifest.name]
        for rec in records:
            if rec.manifest.version_id == manifest.version_id:
                info = manifest.blocks[index]
                return rec.data[info.offset : info.offset + info.length]
        raise UpstreamOffline("版本已不存在")
