"""本地块缓存仓库。

磁盘布局（所有写入都走“临时文件 + fsync + 原子 rename”）::

    <root>/
      manifests/<name>/<version_id>.json        不可变清单
      blocks/
        verified/<bucket>/<sha256>              已校验完整块（内容寻址、跨版本去重）
        partial/<bucket>/<sha256>.<pid>.<n>.part  未下完的块，可断点续传
        invalid/<bucket>/<sha256>.<pid>.<n>.bad   校验失败/超长的隔离块

块的五种状态见 :class:`BlockState`。进程重新打开仓库时 :meth:`LocalStore.recover`
会扫描全目录，把每个块归入 verified / partial / invalid / orphan，缺失块记为
missing——三种“未完成”形态被严格区分，partial 保留字节用于续传，invalid 隔离
留证，missing 只存在于清单层面。
"""

from __future__ import annotations

import hashlib
import os
import threading
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from .exceptions import (
    BlockCorrupted,
    UpstreamError,
    VersionNotFound,
)
from .manifest import (
    BlockInfo,
    Manifest,
    atomic_write_json,
    fsync_dir,
    iter_manifest_files,
    manifest_relative_path,
)

# 单次 read 的块大小；与 manifest.block_size 无关，只是 IO 缓冲。
_IO_CHUNK = 64 * 1024
# 每收到这么多字节 fsync 一次部分块，兼顾崩溃安全与写放大。
_PARTIAL_FSYNC_BYTES = 512 * 1024


class BlockState(Enum):
    """块在本地仓库中的状态。"""

    VERIFIED = "verified"  # 完整且哈希校验通过，可直接读
    PARTIAL = "partial"  # 下载中断，字节保留，可续传
    INVALID = "invalid"  # 校验失败/超长，已隔离，需重新下载
    MISSING = "missing"  # 清单引用但本地没有任何字节
    ORPHAN = "orphan"  # 完整块但没有任何 manifest 引用（恢复期概念）


@dataclass
class RecoveryReport:
    """:meth:`LocalStore.recover` 的盘点结果。"""

    root: str
    manifests: int = 0
    verified: int = 0
    partial: int = 0
    invalid: int = 0
    orphan_blocks: int = 0
    stale_partial: int = 0
    # (文件名, version_id) -> 该版本尚缺的块数
    missing: Dict[Tuple[str, str], int] = field(default_factory=dict)

    def summary(self) -> str:
        lines = [
            f"仓库 {self.root} 恢复盘点：",
            f"  manifest            : {self.manifests}",
            f"  已校验块 verified   : {self.verified}",
            f"  部分块 partial      : {self.partial}（保留字节，可续传）",
            f"  失效块 invalid      : {self.invalid}（已隔离）",
            f"  孤儿块 orphan       : {self.orphan_blocks}（无清单引用，待 GC）",
            f"  清理过期 partial    : {self.stale_partial}",
        ]
        if self.missing:
            lines.append("  缺失块 missing（按版本）:")
            for (name, vid), n in sorted(self.missing.items()):
                lines.append(f"    - {name} {vid[:12]}… : {n}")
        else:
            lines.append("  缺失块 missing      : 0")
        return "\n".join(lines)


@dataclass
class GCReport:
    """:meth:`LocalStore.gc` 的清理结果。"""

    removed_manifests: int = 0
    removed_verified: int = 0
    removed_partial: int = 0
    removed_invalid: int = 0

    def summary(self) -> str:
        return (
            f"GC：删除 manifest {self.removed_manifests} 份，"
            f"verified {self.removed_verified}、partial {self.removed_partial}、"
            f"invalid {self.removed_invalid} 块"
        )


class LocalStore:
    """线程安全的本地块缓存。"""

    def __init__(self, root: str, upstream, auto_recover: bool = True):
        self.root = os.path.abspath(root)
        self.upstream = upstream
        self._lock = threading.RLock()
        # (version_id, block_index) -> 完成事件；保证同一块只下载一次
        self._inflight: Dict[Tuple[str, int], threading.Event] = {}
        self._inflight_error: Dict[Tuple[str, int], BaseException] = {}
        # 版本钉住计数：打开中的 Reader + 显式 pin
        self._pins: Dict[Tuple[str, str], int] = {}
        # name -> {version_id: Manifest}
        self._manifests: Dict[str, Dict[str, Manifest]] = {}

        for sub in ("manifests", "blocks/verified", "blocks/partial", "blocks/invalid"):
            os.makedirs(os.path.join(self.root, sub), exist_ok=True)
        self._last_recovery: Optional[RecoveryReport] = None
        if auto_recover:
            self.recover()

    # ------------------------------------------------------------------ #
    # 路径
    # ------------------------------------------------------------------ #
    def _manifest_path(self, manifest: Manifest) -> str:
        return os.path.join(
            self.root, manifest_relative_path(manifest.name, manifest.version_id)
        )

    @staticmethod
    def _bucket(sha256: str) -> str:
        return sha256[:2]

    def verified_path(self, sha256: str) -> str:
        return os.path.join(self.root, "blocks", "verified", self._bucket(sha256), sha256)

    def _partial_dir(self, sha256: str) -> str:
        return os.path.join(self.root, "blocks", "partial", self._bucket(sha256))

    def _invalid_dir(self, sha256: str) -> str:
        return os.path.join(self.root, "blocks", "invalid", self._bucket(sha256))

    def _new_partial_path(self, sha256: str) -> str:
        d = self._partial_dir(sha256)
        os.makedirs(d, exist_ok=True)
        return os.path.join(d, f"{sha256}.{os.getpid()}.{uuid.uuid4().hex[:8]}.part")

    def _quarantine(self, path: str, sha256: str, reason: str) -> str:
        """把坏文件移动到 invalid 目录，返回新路径。"""
        d = self._invalid_dir(sha256)
        os.makedirs(d, exist_ok=True)
        dst = os.path.join(d, f"{sha256}.{os.getpid()}.{uuid.uuid4().hex[:8]}.{reason}.bad")
        os.replace(path, dst)
        fsync_dir(d)
        return dst

    # ------------------------------------------------------------------ #
    # 恢复：区分 verified / partial / invalid / orphan / missing
    # ------------------------------------------------------------------ #
    def recover(self) -> RecoveryReport:
        """扫描仓库并盘点所有块，返回 :class:`RecoveryReport`。

        - manifest 全量重新加载（manifest 本身是原子写的，要么完整要么不存在）
        - partial 零字节文件直接删除（没有续传价值）；超长 partial 隔离为 invalid
        - 无 manifest 引用的 verified 块标为 orphan（不立即删，交给 GC）
        """
        with self._lock:
            report = RecoveryReport(root=self.root)
            self._manifests.clear()

            referenced: Dict[str, List[Manifest]] = {}
            for path in iter_manifest_files(self.root):
                try:
                    with open(path, "r", encoding="utf-8") as f:
                        m = Manifest.from_json(f.read())
                except (ValueError, OSError):
                    # 损坏/半截 manifest：原子写策略下正常不会出现，出现则隔离
                    d = os.path.join(self.root, "manifests", "_bad")
                    os.makedirs(d, exist_ok=True)
                    os.replace(path, os.path.join(d, os.path.basename(path) + ".bad"))
                    continue
                self._manifests.setdefault(m.name, {})[m.version_id] = m
                report.manifests += 1
                for b in m.blocks:
                    referenced.setdefault(b.sha256, []).append(m)

            # --- verified 目录 ---
            verified_root = os.path.join(self.root, "blocks", "verified")
            for dirpath, _dirs, files in os.walk(verified_root):
                for fn in files:
                    report.verified += 1
                    if fn not in referenced:
                        report.orphan_blocks += 1

            # --- invalid 目录（上次运行隔离下来的，只计数） ---
            invalid_root = os.path.join(self.root, "blocks", "invalid")
            for dirpath, _dirs, files in os.walk(invalid_root):
                report.invalid += len(files)

            # --- partial 目录 ---
            partial_root = os.path.join(self.root, "blocks", "partial")
            length_by_sha: Dict[str, int] = {}
            for sha, ms in referenced.items():
                # 同哈希在任何引用它的 manifest 中块长都相同（内容寻址）
                m = ms[0]
                length_by_sha[sha] = next(
                    b.length for b in m.blocks if b.sha256 == sha
                )
            for dirpath, _dirs, files in os.walk(partial_root):
                for fn in files:
                    sha = fn.split(".", 1)[0]
                    full = os.path.join(dirpath, fn)
                    if sha not in referenced:
                        os.unlink(full)  # 无主 partial，直接清理
                        report.stale_partial += 1
                        continue
                    try:
                        size = os.path.getsize(full)
                    except OSError:
                        report.stale_partial += 1
                        continue
                    expected = length_by_sha[sha]
                    if size == 0:
                        os.unlink(full)
                        report.stale_partial += 1
                    elif size > expected:
                        self._quarantine(full, sha, "oversize")
                        report.invalid += 1
                        report.stale_partial += 1
                    else:
                        report.partial += 1

            # --- 清单层面的 missing 统计 ---
            for name, versions in self._manifests.items():
                for vid, m in versions.items():
                    missing = sum(
                        1
                        for b in m.blocks
                        if not os.path.exists(self.verified_path(b.sha256))
                    )
                    if missing:
                        report.missing[(name, vid)] = missing
            self._last_recovery = report
            return report

    @property
    def last_recovery(self) -> Optional[RecoveryReport]:
        return self._last_recovery

    # ------------------------------------------------------------------ #
    # manifest 管理与版本解析
    # ------------------------------------------------------------------ #
    def save_manifest(self, manifest: Manifest) -> str:
        """幂等保存 manifest，返回其本地路径。"""
        with self._lock:
            path = self._manifest_path(manifest)
            if not os.path.exists(path):
                atomic_write_json(path, manifest)
            self._manifests.setdefault(manifest.name, {})[manifest.version_id] = manifest
            return path

    def local_versions(self, name: str) -> List[Manifest]:
        """返回本地已缓存的该文件全部版本（按 version 标签排序）。"""
        with self._lock:
            return sorted(
                self._manifests.get(name, {}).values(),
                key=lambda m: m.version,
            )

    def load_local_manifest(
        self, name: str, version_id: Optional[str] = None
    ) -> Optional[Manifest]:
        """读本地 manifest；``version_id=None`` 时返回本地最新的一份。"""
        with self._lock:
            versions = self._manifests.get(name)
            if not versions:
                return None
            if version_id is not None:
                return versions.get(version_id)
            return sorted(versions.values(), key=lambda m: m.version)[-1]

    def resolve(
        self,
        name: str,
        version: Optional[str] = None,
        allow_cached: bool = False,
    ) -> Manifest:
        """解析并落盘 manifest。

        :param allow_cached: 为 ``True`` 时**只查本地**、完全不访问上游，
            用于离线打开已缓存版本。离线语义下不再有“最新版”概念：
            - 指定 ``version`` 标签：返回本地匹配的版本；
            - 不指定：返回本地最近保存的一份（旧读者自己会持有 manifest，
              不依赖这里的选择）。
        """
        if allow_cached:
            if version is None:
                cached = self.load_local_manifest(name)
            else:
                cached = next(
                    (
                        m
                        for m in self.local_versions(name)
                        if m.version == version
                    ),
                    None,
                )
            if cached is None:
                raise VersionNotFound(
                    f"离线模式下本地没有文件 {name!r} 的可用缓存"
                )
            return cached

        manifest = self.upstream.head(name, version)
        # 指定了具体版本标签时，上游返回什么就钉什么；
        # version=None 时上游给最新版，本地旧版原样保留、互不覆盖。
        self.save_manifest(manifest)
        return manifest

    def resolve_version_id(self, name: str, version_id: str) -> Manifest:
        """按内容指纹打开本地版本（离线重开同一版的精确入口）。"""
        manifest = self.load_local_manifest(name, version_id)
        if manifest is None:
            raise VersionNotFound(
                f"本地没有文件 {name!r} 的版本 {version_id[:12]}…"
            )
        return manifest

    # ------------------------------------------------------------------ #
    # 块状态与同步取块
    # ------------------------------------------------------------------ #
    def block_state(self, manifest: Manifest, index: int) -> BlockState:
        with self._lock:
            info = manifest.blocks[index]
            if os.path.exists(self.verified_path(info.sha256)):
                return BlockState.VERIFIED
            if self._find_partial(info.sha256) is not None:
                return BlockState.PARTIAL
            if self._find_invalid(info.sha256) is not None:
                return BlockState.INVALID
            return BlockState.MISSING

    def snapshot_states(self, manifest: Manifest) -> List[BlockState]:
        return [self.block_state(manifest, i) for i in range(len(manifest.blocks))]

    def missing_blocks(self, manifest: Manifest) -> List[int]:
        return [
            i
            for i, b in enumerate(manifest.blocks)
            if not os.path.exists(self.verified_path(b.sha256))
        ]

    def is_complete(self, manifest: Manifest) -> bool:
        return not self.missing_blocks(manifest)

    def _find_partial(self, sha256: str) -> Optional[str]:
        d = self._partial_dir(sha256)
        if not os.path.isdir(d):
            return None
        candidates = [
            os.path.join(d, fn)
            for fn in os.listdir(d)
            if fn.startswith(sha256 + ".") and fn.endswith(".part")
        ]
        if not candidates:
            return None
        # 多个 partial（例如上次有并发下载者）时续传字节最多的那个
        return max(candidates, key=lambda p: os.path.getsize(p))

    def _find_invalid(self, sha256: str) -> Optional[str]:
        d = self._invalid_dir(sha256)
        if not os.path.isdir(d):
            return None
        for fn in os.listdir(d):
            if fn.startswith(sha256 + "."):
                return os.path.join(d, fn)
        return None

    def ensure_block(self, manifest: Manifest, index: int) -> str:
        """确保某块已校验落盘，返回 verified 块路径。

        同进程内同一块的并发请求会合并为一次下载，其余线程等待结果；
        下载失败抛出 :class:`UpstreamError`，已收字节保留为 partial，
        下次调用（或调度器重提）自动从断点续传。
        """
        info = manifest.blocks[index]
        key = (manifest.version_id, index)
        final = self.verified_path(info.sha256)
        if os.path.exists(final):
            return final

        with self._lock:
            event = self._inflight.get(key)
            if event is None:
                event = threading.Event()
                self._inflight[key] = event
                leader = True
            else:
                leader = False

        if not leader:
            event.wait()
            if os.path.exists(final):
                return final
            with self._lock:
                err = self._inflight_error.get(key)
            if err is not None:
                raise err
            # 事件已置位但块仍不在：换个调用方重试一次
            return self.ensure_block(manifest, index)

        try:
            self._download(manifest, info)
        except BaseException as exc:
            with self._lock:
                self._inflight_error[key] = exc
            raise
        finally:
            with self._lock:
                self._inflight.pop(key, None)
                self._inflight_error.pop(key, None)
                event.set()
        if not os.path.exists(final):
            # 理论不可达：_download 成功即已 rename，防御性兜底
            raise UpstreamError(f"块 {index} 下载结束但 verified 文件缺失")
        return final

    def _download(self, manifest: Manifest, info: BlockInfo) -> None:
        """执行（可续传的）块下载并原子落盘。"""
        partial = self._find_partial(info.sha256)
        if partial is None:
            partial = self._new_partial_path(info.sha256)
            resume_at = 0
        else:
            resume_at = os.path.getsize(partial)
            if resume_at > info.length:
                self._quarantine(partial, info.sha256, "oversize")
                partial = self._new_partial_path(info.sha256)
                resume_at = 0

        stream = self.upstream.open_block(manifest, info.index, resume_at)
        written = resume_at
        since_fsync = 0
        try:
            with open(partial, "ab") as f:
                while written < info.length:
                    chunk = stream.read(min(_IO_CHUNK, info.length - written))
                    if not chunk:
                        # 裸流提前 EOF：再探一次，把“中途断连”异常逼出来
                        # （RawIOBase.read 对短读不会自动再调 readinto）
                        probe = stream.read(1)
                        if not probe:
                            break
                        chunk = probe
                    f.write(chunk)
                    written += len(chunk)
                    since_fsync += len(chunk)
                    if since_fsync >= _PARTIAL_FSYNC_BYTES:
                        f.flush()
                        os.fsync(f.fileno())
                        since_fsync = 0
                f.flush()
                os.fsync(f.fileno())
        except UpstreamError:
            # 保留 partial：下次 ensure_block 从 written 处发 Range 续传
            raise
        finally:
            stream.close()

        if written != info.length:
            raise UpstreamError(
                f"块 {info.index} 下载长度不符: 期望 {info.length}，实得 {written}"
            )

        h = hashlib.sha256()
        with open(partial, "rb") as f:
            while True:
                chunk = f.read(_IO_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
        if h.hexdigest() != info.sha256:
            self._quarantine(partial, info.sha256, "hashmismatch")
            raise BlockCorrupted(f"块 {info.index} 哈希校验失败，已隔离为 invalid")

        final = self.verified_path(info.sha256)
        os.makedirs(os.path.dirname(final), exist_ok=True)
        os.replace(partial, final)  # 内容寻址：同名即同内容，replace 天然幂等
        fsync_dir(os.path.dirname(final))
        # 清掉同哈希的其他残留 partial（崩溃后可能并存多个）
        d = self._partial_dir(info.sha256)
        if os.path.isdir(d):
            for fn in os.listdir(d):
                if fn.startswith(info.sha256 + ".") and fn.endswith(".part"):
                    os.unlink(os.path.join(d, fn))

    def wait_block(self, manifest: Manifest, index: int, timeout: Optional[float] = None) -> bool:
        """等待块变为 verified（含正在进行的下载），返回是否成功。"""
        info = manifest.blocks[index]
        if os.path.exists(self.verified_path(info.sha256)):
            return True
        key = (manifest.version_id, index)
        with self._lock:
            event = self._inflight.get(key)
        if event is None:
            return os.path.exists(self.verified_path(info.sha256))
        event.wait(timeout)
        return os.path.exists(self.verified_path(info.sha256))

    # ------------------------------------------------------------------ #
    # 两种补齐策略
    # ------------------------------------------------------------------ #
    def fetch_hot(self, manifest: Manifest, indices: Sequence[int]) -> None:
        """同步只取热点块（按需补齐策略的“先拿热点”阶段）。"""
        for i in indices:
            self.ensure_block(manifest, i)

    def fetch_all(
        self,
        manifest: Manifest,
        progress: Optional[Callable[[int, int], None]] = None,
        fail_fast: bool = True,
    ) -> List[Tuple[int, BaseException]]:
        """顺序补齐整个版本（本地完整副本策略）。

        :return: [(块下标, 异常), …]，空列表表示全部 verified。
        """
        failures: List[Tuple[int, BaseException]] = []
        total = len(manifest.blocks)
        for i in range(total):
            try:
                self.ensure_block(manifest, i)
            except BaseException as exc:  # 记录失败，块留 partial，后续可续
                failures.append((i, exc))
                if fail_fast:
                    break
            if progress is not None:
                progress(i + 1, total)
        return failures

    # ------------------------------------------------------------------ #
    # 版本钉住与 GC
    # ------------------------------------------------------------------ #
    def pin(self, manifest: Manifest) -> None:
        key = (manifest.name, manifest.version_id)
        with self._lock:
            self._pins[key] = self._pins.get(key, 0) + 1

    def unpin(self, manifest: Manifest) -> None:
        key = (manifest.name, manifest.version_id)
        with self._lock:
            n = self._pins.get(key, 0)
            if n <= 1:
                self._pins.pop(key, None)
            else:
                self._pins[key] = n - 1

    def is_pinned(self, manifest: Manifest) -> bool:
        return (manifest.name, manifest.version_id) in self._pins

    def gc(self, keep_versions: Optional[Dict[str, Sequence[str]]] = None) -> GCReport:
        """回收无引用块，并可按版本下线清单。

        :param keep_versions: ``{文件名: [要保留的 version_id, …]}``；
            被钉住（打开中的读者 / 显式 pin）的版本始终保留。
            为 ``None`` 时不删任何 manifest，只清扫孤儿块与隔离区。
        """
        with self._lock:
            report = GCReport()
            keep_versions = keep_versions or {}

            # 1) 决定保留哪些 manifest
            retained: Dict[str, Dict[str, Manifest]] = {}
            for name, versions in self._manifests.items():
                keep = set(keep_versions.get(name, ()))
                for vid, m in versions.items():
                    if vid in keep or (m.name, vid) in self._pins:
                        retained.setdefault(name, {})[vid] = m
                    elif name not in keep_versions:
                        # 未提及的文件：默认全保留
                        retained.setdefault(name, {})[vid] = m
                    else:
                        os.unlink(self._manifest_path(m))
                        report.removed_manifests += 1

            referenced_sha = {
                b.sha256
                for versions in retained.values()
                for m in versions.values()
                for b in m.blocks
            }

            # 2) verified：无引用即 orphan，删除
            verified_root = os.path.join(self.root, "blocks", "verified")
            for dirpath, _dirs, files in os.walk(verified_root):
                for fn in files:
                    if fn not in referenced_sha:
                        os.unlink(os.path.join(dirpath, fn))
                        report.removed_verified += 1

            # 3) partial：无引用删除；有引用保留（可能还要续传）
            partial_root = os.path.join(self.root, "blocks", "partial")
            for dirpath, _dirs, files in os.walk(partial_root):
                for fn in files:
                    sha = fn.split(".", 1)[0]
                    if sha not in referenced_sha:
                        os.unlink(os.path.join(dirpath, fn))
                        report.removed_partial += 1

            # 4) invalid：隔离区每次 GC 清空
            invalid_root = os.path.join(self.root, "blocks", "invalid")
            for dirpath, _dirs, files in os.walk(invalid_root):
                for fn in files:
                    os.unlink(os.path.join(dirpath, fn))
                    report.removed_invalid += 1

            self._manifests = retained
            return report
