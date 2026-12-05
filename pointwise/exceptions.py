"""pointwise 的异常层次。"""

from __future__ import annotations


class PointwiseError(Exception):
    """本包所有异常的基类。"""


class UpstreamError(PointwiseError):
    """与上游通信时发生的可恢复错误（断流、连接重置等）。

    抛出该异常时，已经下载到本地的字节会保留为 partial 块，下次取块
    自动从断点续传。
    """


class UpstreamUnavailable(UpstreamError):
    """上游服务当前不可用（进程未就绪、HTTP 5xx、连接被拒等）。"""


class UpstreamOffline(UpstreamUnavailable):
    """文件已被发布者下线，或上游明确拒绝再提供该文件。"""


class VersionNotFound(PointwiseError):
    """上游不存在指定的文件名 / 版本。"""


class BlockCorrupted(PointwiseError):
    """下载完成后校验哈希不通过；坏块会被隔离为 invalid。"""


class BlockMissing(PointwiseError):
    """本地没有该块且无法从上游补齐（例如离线场景）。"""
