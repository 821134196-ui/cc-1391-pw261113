"""pointwise —— 可随机访问的远程文件本地副本（按块缓存 / 版本钉住）。

公开入口：
    - :class:`pointwise.upstream.SimUpstream`  模拟上游（测试与演示用）
    - :class:`pointwise.http_upstream.HttpUpstream`  基于 HTTP Range 的真实上游
    - :class:`pointwise.store.LocalStore`      本地块缓存（含恢复、GC、后台预取）
    - :class:`pointwise.reader.Reader`         钉住某一版本的可随机访问读者
"""

from .exceptions import (
    BlockCorrupted,
    PointwiseError,
    UpstreamError,
    UpstreamOffline,
    UpstreamUnavailable,
    VersionNotFound,
)
from .manifest import BlockInfo, Manifest, build_manifest
from .store import LocalStore, RecoveryReport, BlockState, GCReport
from .reader import Reader
from .upstream import SimUpstream

__all__ = [
    "BlockInfo",
    "Manifest",
    "build_manifest",
    "LocalStore",
    "RecoveryReport",
    "GCReport",
    "BlockState",
    "Reader",
    "SimUpstream",
    "PointwiseError",
    "UpstreamError",
    "UpstreamOffline",
    "UpstreamUnavailable",
    "VersionNotFound",
    "BlockCorrupted",
]

__version__ = "1.0.0"
