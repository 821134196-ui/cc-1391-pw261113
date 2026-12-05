"""清单的切块、指纹、序列化与原子写入测试。"""

import json
import os
import tempfile
import unittest

from pointwise.manifest import (
    MANIFEST_FORMAT,
    Manifest,
    atomic_write_json,
    build_manifest,
    manifest_relative_path,
)


class ManifestTests(unittest.TestCase):
    def test_chunking_and_offsets(self):
        data = bytes(range(256)) * 3  # 768 字节，块 128 -> 6 块
        m = build_manifest("f", "v1", data, block_size=128)
        self.assertEqual(len(m.blocks), 6)
        self.assertEqual(m.size, 768)
        self.assertEqual(m.blocks[-1].length, 768 - 5 * 128)
        for i, b in enumerate(m.blocks):
            self.assertEqual(b.offset, i * 128)
            self.assertEqual(b.index, i)

    def test_version_id_content_addressed(self):
        a = build_manifest("f", "v1", b"hello world", 4)
        b = build_manifest("other-name", "v9", b"hello world", 4)
        # 内容相同 -> version_id 相同，与文件名/版本标签无关
        self.assertEqual(a.version_id, b.version_id)
        c = build_manifest("f", "v2", b"hello world!", 4)
        self.assertNotEqual(a.version_id, c.version_id)

    def test_json_roundtrip_stable(self):
        m = build_manifest("f", "v1", bytes(i % 256 for i in range(300)), 64)
        again = Manifest.from_json(m.to_json())
        self.assertEqual(again, m)
        # sort_keys 保证字节级稳定
        self.assertEqual(m.to_json(), json.dumps(m.to_dict(), sort_keys=True))

    def test_block_at(self):
        m = build_manifest("f", "v1", bytes(i % 256 for i in range(300)), 64)
        self.assertEqual(m.block_at(0), 0)
        self.assertEqual(m.block_at(63), 0)
        self.assertEqual(m.block_at(64), 1)
        self.assertEqual(m.block_at(299), 4)
        with self.assertRaises(EOFError):
            m.block_at(300)
        with self.assertRaises(ValueError):
            m.block_at(-1)

    def test_atomic_write_and_reload(self):
        m = build_manifest("f", "v1", bytes(i % 256 for i in range(200)), 64)
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, manifest_relative_path("f", m.version_id))
            atomic_write_json(path, m)
            # 目录里不应残留临时文件
            parent = os.path.dirname(path)
            self.assertEqual([f for f in os.listdir(parent) if f.startswith(".tmp-")], [])
            with open(path, encoding="utf-8") as f:
                loaded = Manifest.from_json(f.read())
            self.assertEqual(loaded, m)
            # 幂等：再写一次不报错
            atomic_write_json(path, m)

    def test_unsupported_format(self):
        d = build_manifest("f", "v1", b"x", 4).to_dict()
        d["format"] = MANIFEST_FORMAT + 1
        with self.assertRaises(ValueError):
            Manifest.from_dict(d)


if __name__ == "__main__":
    unittest.main()
