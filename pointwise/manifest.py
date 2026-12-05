"""不可变的版本清单（manifest）。

每个文件版本对应一份 manifest：
    - name / version：文件名与发布者给定的版本标签
    - version_id：由全部块哈希派生的内容指纹，与发布者无关、全局唯一
    - blocks：定长切块（最后一块可更短），每块记录偏移、长度、SHA-256

manifest 一旦生成即不可变；本地读者打开文件时拿到的是 manifest 的快照，
上游随后发布新版或下线文件，都不会影响这份快照，因此“旧读者永远读旧版”。
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from dataclasses import dataclass, field
from typing import Iterable, List, Sequence

# manifest JSON 的格式版本，将来结构演进时用它做兼容判断。
MANIFEST_FORMAT = 1
DEFAULT_BLOCK_SIZE = 128 * 1024  # 128 KiB


@dataclass(frozen=True)
class BlockInfo:
    """一个块的定位与校验信息。"""

    index: int
    offset: int
    length: int
    sha256: str  # 十六进制摘要

    def to_dict(self) -> dict:
        return {
            "index": self.index,
            "offset": self.offset,
            "length": self.length,
            "sha256": self.sha256,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "BlockInfo":
        return cls(
            index=int(d["index"]),
            offset=int(d["offset"]),
            length=int(d["length"]),
            sha256=str(d["sha256"]),
        )


@dataclass(frozen=True)
class Manifest:
    """某文件某一版本的完整描述（不可变）。"""

    name: str
    version: str
    version_id: str
    block_size: int
    size: int
    blocks: Sequence[BlockInfo] = field(default_factory=tuple)

    def block_at(self, position: int) -> int:
        """返回覆盖绝对偏移 ``position`` 的块下标。"""
        if position < 0:
            raise ValueError(f"position 不能为负: {position}")
        if position >= self.size:
            raise EOFError(f"position={position} 超出文件长度 {self.size}")
        return position // self.block_size

    def to_dict(self) -> dict:
        return {
            "format": MANIFEST_FORMAT,
            "name": self.name,
            "version": self.version,
            "version_id": str(self.version_id),
            "block_size": self.block_size,
            "size": self.size,
            "blocks": [b.to_dict() for b in self.blocks],
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Manifest":
        fmt = int(d.get("format", 0))
        if fmt != MANIFEST_FORMAT:
            raise ValueError(f"不支持的 manifest 格式版本: {fmt}")
        blocks: List[BlockInfo] = tuple(
            sorted(
                (BlockInfo.from_dict(b) for b in d["blocks"]),
                key=lambda b: b.index,
            )
        )
        return cls(
            name=str(d["name"]),
            version=str(d["version"]),
            version_id=str(d["version_id"]),
            block_size=int(d["block_size"]),
            size=int(d["size"]),
            blocks=blocks,
        )

    def to_json(self) -> str:
        # sort_keys 保证字节级稳定输出，便于复现与 diff。
        return json.dumps(self.to_dict(), sort_keys=True, ensure_ascii=False)

    @classmethod
    def from_json(cls, text: str) -> "Manifest":
        return cls.from_dict(json.loads(text))


def build_manifest(
    name: str,
    version: str,
    data: bytes,
    block_size: int = DEFAULT_BLOCK_SIZE,
) -> Manifest:
    """对完整文件内容切块并生成清单。

    块哈希用 SHA-256；``version_id`` 再对“所有块哈希按序拼接”做一次
    SHA-256，内容相同的两个版本必然得到相同的 version_id。
    """
    if block_size <= 0:
        raise ValueError("block_size 必须为正数")
    blocks: List[BlockInfo] = []
    digest = hashlib.sha256()
    offset = 0
    index = 0
    view = memoryview(data)
    while offset < len(data):
        chunk = bytes(view[offset : offset + block_size])
        h = hashlib.sha256(chunk).hexdigest()
        blocks.append(BlockInfo(index=index, offset=offset, length=len(chunk), sha256=h))
        digest.update(h.encode("ascii"))
        offset += len(chunk)
        index += 1
    return Manifest(
        name=name,
        version=version,
        version_id=digest.hexdigest(),
        block_size=block_size,
        size=len(data),
        blocks=tuple(blocks),
    )


def manifest_relative_path(name: str, version_id: str) -> str:
    """manifest 在本地仓库中的相对路径。"""
    return os.path.join("manifests", name, f"{version_id}.json")


def atomic_write_json(path: str, manifest: Manifest) -> None:
    """原子写入 manifest：同目录临时文件 + fsync + rename。"""
    directory = os.path.dirname(path)
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp-", suffix=".json", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(manifest.to_json())
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
        fsync_dir(directory)
    except BaseException:
        _silent_unlink(tmp_path)
        raise


def fsync_dir(path: str) -> None:
    """对目录本身 fsync，保证 rename 等元数据落盘。"""
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):  # Linux 上可用，macOS 无此标志
        flags |= os.O_DIRECTORY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _silent_unlink(path: str) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def iter_manifest_files(root: str) -> Iterable[str]:
    """遍历本地仓库中的全部 manifest 文件路径。"""
    base = os.path.join(root, "manifests")
    if not os.path.isdir(base):
        return
    for dirpath, _dirs, files in os.walk(base):
        for fn in files:
            if fn.endswith(".json"):
                yield os.path.join(dirpath, fn)
