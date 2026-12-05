"""跨进程崩溃恢复测试（真正的独立操作系统进程）。

三个脚本阶段，通过环境变量传递缓存目录，用文件系统作为唯一共享状态：

    stage1: 断流上游下载块 0/1，留下 partial 后进程退出；
    stage2: 新进程打开同一缓存目录，断言 recover() 识别出 partial、
            missing 计数正确，然后关闭断流开关并续传完整；
    stage3: 第三个进程在“上游彻底不可达”的情况下纯本地打开，
            验证 verified 块可读、缺块抛 BlockMissing。

用 ``sys.executable -I`` 启动子进程，模拟用户重新运行程序。
"""

import os
import subprocess
import sys
import tempfile
import textwrap
import unittest

from tests._base import BLOCK, make_data


HELPER = textwrap.dedent(
    """
    import os, sys, json
    sys.path.insert(0, {project!r})
    from pointwise import SimUpstream, LocalStore, Reader
    from pointwise.exceptions import UpstreamUnavailable, BlockMissing

    root = os.environ["PW_CACHE"]
    stage = sys.argv[1]
    data = bytes((7 * 7 + i * 251 + (i // 256)) % 256 for i in range({size}))

    if stage == "stage1":
        up = SimUpstream(block_size={block}, fail_after_bytes=50)
        up.publish("f", data, "v1")
        store = LocalStore(root, up)
        m = store.resolve("f")
        partial = 0
        for i in range(2):
            try:
                store.ensure_block(m, i)
            except UpstreamUnavailable:
                partial += 1
        assert partial == 2
        print(json.dumps({{"partial": partial, "version_id": m.version_id}}))

    elif stage == "stage2":
        up = SimUpstream(block_size={block})  # 断流已恢复
        up.publish("f", data, "v1")
        store = LocalStore(root, up)
        report = store.last_recovery
        assert report.partial == 2, report.partial
        m = store.local_versions("f")[0]
        # 只续传此前的两块 partial，其余块刻意保持 missing
        for i in (0, 1):
            store.ensure_block(m, i)
        assert store.block_state(m, 0).value == "verified"
        assert len(store.missing_blocks(m)) == len(m.blocks) - 2
        print(json.dumps({{"verified": report.verified, "partial": report.partial}}))

    elif stage == "stage3":
        # 上游不可达（指向未启动的端口由 SimUpstream 的 unavailable 模拟）
        up = SimUpstream(block_size={block})
        up.set_unavailable(True)
        store = LocalStore(root, up)
        m = store.local_versions("f")[0]
        r = Reader.open(store, "f", version_id=m.version_id)
        ok = r.pread({block}, 0) == data[:{block}]
        try:
            r.pread({block}, {block} * 2)
        except BlockMissing:
            print(json.dumps({{"local_read": ok, "missing_block_rejected": True}}))
        else:
            raise AssertionError("缺块应抛 BlockMissing")
        r.close()
    """
)


class CrossProcessRecoveryTests(unittest.TestCase):
    def test_three_stage_process_recovery(self):
        project = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        size = BLOCK * 4 + 33
        script = HELPER.format(project=project, size=size, block=BLOCK)

        with tempfile.TemporaryDirectory() as cache:
            env = dict(os.environ, PW_CACHE=cache)

            def run(stage):
                # -I 隔离模式运行，证明不依赖 cwd / 环境里的 PYTHONPATH
                proc = subprocess.run(
                    [sys.executable, "-I", "-c", script, stage],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
                self.assertEqual(
                    proc.returncode, 0,
                    msg=f"{stage} 失败:\nSTDOUT:{proc.stdout}\nSTDERR:{proc.stderr}",
                )
                return proc.stdout.strip()

            out1 = run("stage1")
            self.assertIn('"partial": 2', out1)
            out2 = run("stage2")
            self.assertIn('"partial": 2', out2)
            out3 = run("stage3")
            self.assertIn('"missing_block_rejected": true', out3)

    def test_on_disk_layout_is_self_describing(self):
        """不依赖任何进程内状态，直接检查磁盘布局约定。"""
        project = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        size = BLOCK * 2
        script = HELPER.format(project=project, size=size, block=BLOCK)
        with tempfile.TemporaryDirectory() as cache:
            env = dict(os.environ, PW_CACHE=cache)
            subprocess.run(
                [sys.executable, "-I", "-c", script, "stage1"],
                env=env, check=True, capture_output=True, text=True, timeout=60,
            )
            manifests = os.listdir(os.path.join(cache, "manifests", "f"))
            self.assertEqual(len(manifests), 1)
            self.assertTrue(manifests[0].endswith(".json"))
            partial_files = []
            for dp, _d, fns in os.walk(os.path.join(cache, "blocks", "partial")):
                partial_files.extend(os.path.join(dp, f) for f in fns)
            self.assertEqual(len(partial_files), 2)
            for p in partial_files:
                self.assertTrue(p.endswith(".part"))
                self.assertEqual(os.path.getsize(p), 50)


if __name__ == "__main__":
    unittest.main()
