"""基于 HTTP 的真实上游（标准库实现，用于端到端验证）。

两部分组成：

    - :func:`serve_http`：在 loopback 上启动一个支持 ``Range`` 请求的
      文件服务，发布目录布局与 :class:`~pointwise.upstream.SimUpstream`
      的“不可变版本”模型对应：``<root>/<name>/<version>/data``；
    - :class:`HttpUpstream`：实现 :class:`~pointwise.upstream.Upstream`
      的客户端，``open_block`` 翻译成 ``Range: bytes=offset-`` 请求，
      HTTP 层错误映射回本包的异常层次。

只依赖标准库，测试时随机选端口、用完即关。
"""

from __future__ import annotations

import contextlib
import http.client
import io
import os
import shutil
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional, Tuple
from urllib.parse import quote, unquote, urlsplit

from .exceptions import (
    UpstreamOffline,
    UpstreamUnavailable,
    VersionNotFound,
)
from .manifest import DEFAULT_BLOCK_SIZE, Manifest, build_manifest


class _RangeHandler(BaseHTTPRequestHandler):
    """支持 HEAD/GET Range 的最小文件服务。"""

    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # 安静：测试不打访问日志
        pass

    # ------------------------------------------------------------------ #
    def _resolve(self, url_path: str) -> Optional[str]:
        parts = [p for p in unquote(url_path).split("/") if p]
        if len(parts) != 3 or parts[2] != "data":
            return None
        name, version, _ = parts
        root = self.server.publish_root  # type: ignore[attr-defined]
        # 防目录穿越：规范化后必须仍在发布根之下
        rel = os.path.join(name, version, "data")
        full = os.path.normpath(os.path.join(root, rel))
        if not full.startswith(os.path.abspath(root) + os.sep):
            return None
        return full if os.path.isfile(full) else None

    def _manifest_for(self, full: str, url_path: str) -> Manifest:
        parts = [p for p in unquote(url_path).split("/") if p]
        name, version, _ = parts
        with open(full, "rb") as f:
            data = f.read()
        bs = getattr(self.server, "block_size", DEFAULT_BLOCK_SIZE)
        return build_manifest(name, version, data, bs)

    def do_HEAD(self):  # noqa: N802 - BaseHTTPRequestHandler 命名
        full = self._resolve(urlsplit(self.path).path)
        if full is None:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Length", str(os.path.getsize(full)))
        self.send_header("Accept-Ranges", "bytes")
        self.end_headers()

    def do_GET(self):  # noqa: N802
        url_path = urlsplit(self.path).path
        # 版本发现路由：/_versions/<name> -> 每行一个版本标签
        if url_path.startswith("/_versions/"):
            self._serve_versions(unquote(url_path[len("/_versions/") :]))
            return
        full = self._resolve(url_path)
        if full is None:
            self.send_error(404)
            return
        size = os.path.getsize(full)
        start, end, ranged = self._parse_range(size)
        if start is None:
            self.send_error(416)
            return
        self.send_response(206 if ranged else 200)
        self.send_header("Content-Length", str(end - start + 1))
        self.send_header(
            "Content-Range", f"bytes {start}-{end}/{size}"
        )
        self.send_header("Accept-Ranges", "bytes")
        self.end_headers()
        try:
            with open(full, "rb") as f:
                f.seek(start)
                remaining = end - start + 1
                while remaining > 0:
                    chunk = f.read(min(64 * 1024, remaining))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    remaining -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            return

    def _serve_versions(self, name: str) -> None:
        root = self.server.publish_root  # type: ignore[attr-defined]
        d = os.path.join(os.path.abspath(root), name)
        if not os.path.isdir(d):
            self.send_error(404)
            return
        versions = sorted(
            e for e in os.listdir(d) if os.path.isfile(os.path.join(d, e, "data"))
        )
        body = ("\n".join(versions)).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(body)

    def _parse_range(self, size: int) -> Tuple[Optional[int], int, bool]:
        header = self.headers.get("Range")
        if not header:
            return 0, size - 1, False
        if not header.startswith("bytes="):
            return None, 0, False
        spec = header[len("bytes=") :]
        if "," in spec or "-" not in spec:
            return None, 0, False
        a, b = spec.split("-", 1)
        try:
            start = 0 if a == "" else int(a)
            end = size - 1 if b == "" else int(b)
        except ValueError:
            return None, 0, False
        if start > end or start >= size:
            return None, 0, False
        return start, min(end, size - 1), True


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, handler, publish_root: str, block_size: int):
        super().__init__(addr, handler)
        self.publish_root = publish_root
        self.block_size = block_size


@contextlib.contextmanager
def serve_http(publish_root: str, block_size: int = DEFAULT_BLOCK_SIZE):
    """启动 loopback HTTP 服务，返回 ``(base_url, publish_fn, unpublish_fn)``。

    发布/下线直接操作发布目录，模拟“带外发布”：服务进程不重启，
    客户端下次 head 就能观察到新版或 404。
    """
    server = _Server(("127.0.0.1", 0), _RangeHandler, publish_root, block_size)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.server_address[1]
    base_url = f"http://127.0.0.1:{port}"

    def publish(name: str, data: bytes, version: str) -> Manifest:
        d = os.path.join(publish_root, name, version)
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, "data"), "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        return build_manifest(name, version, data, block_size)

    def unpublish(name: str) -> None:
        shutil.rmtree(os.path.join(publish_root, name), ignore_errors=True)

    try:
        yield base_url, publish, unpublish
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


class _HttpBlockStream(io.RawIOBase):
    """HTTP GET Range 的响应体流；连接断开/短收映射为 UpstreamError。"""

    def __init__(self, conn: http.client.HTTPConnection, resp, expected: int, upstream):
        super().__init__()
        self._conn = conn
        self._resp = resp
        self._expected = expected  # 本次 Range 还应收到的字节数
        self._received = 0
        self._upstream = upstream

    def readable(self) -> bool:
        return True

    def readinto(self, b):
        try:
            chunk = self._resp.read(len(b))
        except (http.client.HTTPException, OSError) as exc:
            self.close()
            raise UpstreamUnavailable(f"读取上游响应中断: {exc}") from exc
        n = len(chunk)
        if n == 0:
            if self._received < self._expected:
                # 连接被提前关闭：不能当 EOF，否则 LocalStore 会把短块当完成
                self.close()
                raise UpstreamUnavailable(
                    f"上游短收: 期望 {self._expected} 字节，实得 {self._received}"
                )
            return 0
        b[:n] = chunk
        self._received += n
        self._upstream.stats["bytes"] += n
        return n

    def close(self):
        try:
            super().close()
            self._conn.close()
        except Exception:
            pass


class HttpUpstream:
    """HTTP 上游客户端，接口与 :class:`SimUpstream` 对齐。"""

    def __init__(self, base_url: str, block_size: int = DEFAULT_BLOCK_SIZE, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.block_size = block_size
        self.timeout = timeout
        self.stats = {"head": 0, "open_block": 0, "bytes": 0}
        # manifest 缓存：HTTP 服务上的版本不可变，head 一次即可复用
        self._manifest_cache: dict = {}
        self._lock = threading.RLock()

    def _url(self, name: str, version: str) -> str:
        return f"{self.base_url}/{quote(name)}/{quote(version)}/data"

    def _connect(self) -> http.client.HTTPConnection:
        parsed = urlsplit(self.base_url)
        return http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=self.timeout)

    def head(self, name: str, version: Optional[str] = None) -> Manifest:
        with self._lock:
            self.stats["head"] += 1
        if version is None:
            version = self._latest_version(name)
        cache_key = (name, version)
        with self._lock:
            cached = self._manifest_cache.get(cache_key)
        if cached is not None:
            return cached
        # 下载整文件生成 manifest；真实系统里这一步对应 HEAD 拿清单接口，
        # 本演示服务把清单内联为“对不可变对象重新切块”。
        data = self._get_full(name, version)
        manifest = build_manifest(name, version, data, self.block_size)
        with self._lock:
            self._manifest_cache[cache_key] = manifest
        return manifest

    def _latest_version(self, name: str) -> str:
        # 演示服务约定：发布目录下按字典序最大的版本标签即最新
        # （调用方通常使用 v1, v2, … 或时间戳标签）。
        conn = self._connect()
        try:
            conn.request("GET", f"/_versions/{quote(name)}")
            resp = conn.getresponse()
            if resp.status == 404:
                resp.read()
                # 文件已下线与“从未存在”在 HTTP 上同为 404；
                # 对缓存层而言都应进入离线语义，故映射为 UpstreamOffline。
                raise UpstreamOffline(f"文件 {name!r} 在上游不可见（404）")
            if resp.status != 200:
                resp.read()
                raise UpstreamUnavailable(f"查询版本列表失败: HTTP {resp.status}")
            versions = [v for v in resp.read().decode("utf-8").splitlines() if v]
        except (http.client.HTTPException, OSError) as exc:
            raise UpstreamUnavailable(f"上游不可达: {exc}") from exc
        finally:
            conn.close()
        if not versions:
            raise UpstreamOffline(f"文件 {name!r} 在上游不可见（版本列表为空）")
        return sorted(versions)[-1]

    def _get_full(self, name: str, version: str) -> bytes:
        conn = self._connect()
        try:
            conn.request("GET", self._url(name, version).replace(self.base_url, ""))
            resp = conn.getresponse()
            if resp.status == 404:
                resp.read()
                raise VersionNotFound(f"{name!r} 版本 {version!r} 不存在")
            if resp.status != 200:
                resp.read()
                raise UpstreamUnavailable(f"HTTP {resp.status}")
            return resp.read()
        except (http.client.HTTPException, OSError) as exc:
            raise UpstreamUnavailable(f"上游不可达: {exc}") from exc
        finally:
            conn.close()

    def open_block(self, manifest: Manifest, index: int, offset: int = 0):
        with self._lock:
            self.stats["open_block"] += 1
        info = manifest.blocks[index]
        if not 0 <= offset <= info.length:
            raise ValueError(f"块内偏移越界: {offset} / {info.length}")
        path = self._url(manifest.name, manifest.version).replace(self.base_url, "")
        conn = self._connect()
        try:
            headers = {"Range": f"bytes={info.offset + offset}-"}
            conn.request("GET", path, headers=headers)
            resp = conn.getresponse()
            if resp.status == 404:
                body = resp.read()
                conn.close()
                raise UpstreamOffline(
                    f"文件 {manifest.name!r} 已下线（404），无法补齐块 {index}"
                )
            if resp.status not in (200, 206):
                body = resp.read()
                conn.close()
                raise UpstreamUnavailable(f"取块失败: HTTP {resp.status} {body[:64]!r}")
            # 裸流：BufferedReader 的预读会把连接中断吞成 EOF
            return _HttpBlockStream(conn, resp, info.length - offset, self)
        except UpstreamError:
            raise
        except (http.client.HTTPException, OSError) as exc:
            conn.close()
            raise UpstreamUnavailable(f"上游连接失败: {exc}") from exc

    def publish(self, name: str, data: bytes, version: str) -> Manifest:  # pragma: no cover
        raise NotImplementedError("HTTP 上游请使用 serve_http 的 publish 函数发布")

    def unpublish(self, name: str) -> None:  # pragma: no cover
        raise NotImplementedError("HTTP 上游请使用 serve_http 的 unpublish 函数下线")
