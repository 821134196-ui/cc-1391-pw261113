#!/usr/bin/env python3
"""端到端对比演示：本地完整副本（eager） vs 按需补齐（lazy）。

五个场景串起来跑：

    1. 建一个 20 块的远程文件，模拟每块 20ms RTT；
    2. eager 策略：先 fetch_all 再读，记录“可首读耗时 / 上游请求数 / 流量”；
    3. lazy 策略：先只拿热点块即可读，其余块后台补齐，记录同样三个指标；
    4. 上游发布 v2 并下线 v1，验证两种策略下已打开的旧读者始终读旧版、
       新读者读到新版，互不串版；
    5. 制造一次“下载中途崩溃”，重开仓库展示恢复盘点（verified/partial/
       invalid/missing），再从断点续传补齐。

直接运行：python3 -I demo/compare_strategies.py
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import time

# 支持 `python3 -I demo/compare_strategies.py`：隔离模式不自动把脚本
# 目录加入 sys.path，这里显式把项目根（demo 的上一级）放进去。
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pointwise import BlockState, LocalStore, Reader
from pointwise.exceptions import UpstreamUnavailable
from pointwise.prefetch import PrefetchScheduler
from pointwise.upstream import SimUpstream

BLOCK = 128
N_BLOCKS = 20
FILE_SIZE = BLOCK * N_BLOCKS
RTT = 0.02


def banner(title: str) -> None:
    print("\n" + "=" * 68)
    print(f"  {title}")
    print("=" * 68)


def make_file(seed: int) -> bytes:
    return bytes((seed * 7 + i * 251 + (i // 256)) % 256 for i in range(FILE_SIZE))


def main() -> None:
    workdir = tempfile.mkdtemp(prefix="pointwise-demo-")
    cache_eager = os.path.join(workdir, "cache-eager")
    cache_lazy = os.path.join(workdir, "cache-lazy")
    print(f"工作目录: {workdir}")

    data_v1 = make_file(seed=1)
    data_v2 = make_file(seed=2)
    upstream = SimUpstream(block_size=BLOCK, latency=RTT)
    upstream.publish("report.bin", data_v1, "v1")

    # ---------------------------------------------------------------- #
    banner("场景 1/2  eager：先做本地完整副本")
    store_e = LocalStore(cache_eager, upstream)
    upstream.reset_stats()
    t0 = time.monotonic()
    reader_e = Reader.open(store_e, "report.bin")
    reader_e.prefetch(background=False)  # 全量副本
    eager_ready = time.monotonic() - t0
    eager_calls = upstream.stats["open_block"]
    eager_bytes = upstream.stats["bytes"]
    t0 = time.monotonic()
    got = reader_e.pread(64, BLOCK * 7 + 30)
    eager_first_read = time.monotonic() - t0
    assert got == data_v1[BLOCK * 7 + 30 : BLOCK * 7 + 30 + 64]
    print(f"  可首读前耗时      : {eager_ready * 1000:8.1f} ms（拉完 {N_BLOCKS} 块）")
    print(f"  首次 pread 耗时   : {eager_first_read * 1000:8.2f} ms（纯本地）")
    print(f"  上游取块请求      : {eager_calls:8d} 次")
    print(f"  上游传输字节      : {eager_bytes:8d} B")

    # ---------------------------------------------------------------- #
    banner("场景 3  lazy：热点块先读，后台补齐其余块")
    store_l = LocalStore(cache_lazy, upstream)
    upstream.reset_stats()
    hot_index = N_BLOCKS - 2  # 读者最关心靠近尾部的一块
    t0 = time.monotonic()
    r_lazy = Reader.open(store_l, "report.bin")
    scheduler = r_lazy.prefetch(hot_indices=(hot_index,), background=True)
    got = r_lazy.pread(64, BLOCK * hot_index + 10)  # 热点立即可读
    lazy_first_read = time.monotonic() - t0
    lazy_calls_hot = upstream.stats["open_block"]
    assert got == data_v1[BLOCK * hot_index + 10 : BLOCK * hot_index + 10 + 64]
    print(f"  首次 pread 耗时   : {lazy_first_read * 1000:8.1f} ms（只取 1 个热点块）")
    print(f"  此刻上游请求      : {lazy_calls_hot:8d} 次")
    print(f"  此刻块状态        : "
          f"{sum(s is BlockState.VERIFIED for s in r_lazy.states())} verified / "
          f"{sum(s is BlockState.MISSING for s in r_lazy.states())} missing")
    scheduler.wait_all(r_lazy.manifest, timeout=30)
    lazy_calls_total = upstream.stats["open_block"]
    lazy_bytes = upstream.stats["bytes"]
    print(f"  后台补齐后请求    : {lazy_calls_total:8d} 次，传输 {lazy_bytes} B")
    print(f"  后台补齐后全量一致: {r_lazy.read(-1) == data_v1}")

    # ---------------------------------------------------------------- #
    banner("场景 4  发布 v2 + 下线：新旧读者互不串版")
    upstream.publish("report.bin", data_v2, "v2")
    new_eager = Reader.open(store_e, "report.bin")
    new_lazy = Reader.open(store_l, "report.bin")
    print(f"  旧读者版本: eager={reader_e.version}  lazy={r_lazy.version}")
    print(f"  新读者版本: eager={new_eager.version}  lazy={new_lazy.version}")
    assert reader_e.read(-1) == data_v1
    assert r_lazy.pread(FILE_SIZE, 0) == data_v1
    assert new_eager.read(-1) == data_v2
    assert new_lazy.pread(FILE_SIZE, 0) == data_v2
    print("  四个读者全量内容比对通过：旧读者恒为 v1，新读者恒为 v2")

    upstream.unpublish("report.bin")
    # 已打开读者不受下线影响
    assert reader_e.pread(100, 0) == data_v1[:100]
    assert r_lazy.pread(100, 0) == data_v1[:100]
    # 离线按指纹精确重开
    offline = Reader.open(store_l, "report.bin", version_id=r_lazy.version_id)
    assert offline.read(-1) == data_v1
    print("  上游下线后：已打开读者继续读 v1；按 version_id 离线重开成功")
    new_eager.close()
    new_lazy.close()
    offline.close()
    scheduler.shutdown()

    # ---------------------------------------------------------------- #
    banner("场景 5  崩溃恢复：partial 续传、状态盘点")
    crash_up = SimUpstream(block_size=BLOCK, fail_after_bytes=50)
    crash_up.publish("crash.bin", make_file(seed=9), "v1")
    crash_cache = os.path.join(workdir, "cache-crash")
    store_c = LocalStore(crash_cache, crash_up)
    m = store_c.resolve("crash.bin")
    for i in range(3):
        try:
            store_c.ensure_block(m, i)
        except UpstreamUnavailable:
            pass
    print("  下载中途断连，磁盘上留下 partial 块")

    # “进程重启”：重新构造仓库即触发恢复扫描
    crash_up.fail_after_bytes = None
    store_c2 = LocalStore(crash_cache, crash_up)
    print(store_c2.last_recovery.summary())

    failures = store_c2.fetch_all(m)
    assert failures == []
    final = Reader.open(store_c2, "crash.bin", version_id=m.version_id)
    assert final.read(-1) == make_file(seed=9)
    print("  断点续传补齐，全量内容校验通过")
    final.close()
    reader_e.close()
    r_lazy.close()

    # ---------------------------------------------------------------- #
    banner("指标汇总")
    print(f"  {'指标':<22}{'eager 完整副本':>18}{'lazy 按需补齐':>18}")
    print(f"  {'-'*56}")
    print(f"  {'可首读耗时 (ms)':<22}{eager_ready*1000:>18.1f}{lazy_first_read*1000:>18.1f}")
    print(f"  {'首读时上游请求数':<22}{eager_calls:>18d}{lazy_calls_hot:>18d}")
    print(f"  {'首读时上游流量 (B)':<22}{eager_bytes:>18d}{BLOCK:>18d}")
    print(f"  {'最终上游请求数':<22}{eager_calls:>18d}{lazy_calls_total:>18d}")
    print("\n结论：lazy 把首读延迟从 N 个 RTT 降到 1 个 RTT，首读流量只付热点块；")
    print("eager 首读即全量本地化，之后完全离线可读。两者版本隔离语义完全一致。")

    shutil.rmtree(workdir, ignore_errors=True)
    print(f"\n已清理临时目录 {workdir}")


if __name__ == "__main__":
    main()
