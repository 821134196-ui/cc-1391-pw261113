"""后台块补齐调度器（按需补齐策略的“后台补齐”阶段）。

一个调度器一个守护线程，从优先队列取任务交给 :class:`LocalStore`。
优先级规则：

    - 热点块（``hot=True``，通常是读者马上要读的块）优先级最高；
    - 其余块按块下标排队，下标越小越靠前（贴近顺序读习惯）；
    - 同一 ``(version_id, index)`` 全局去重，绝不重复下载。

同步读路径（``Reader.pread``）与后台线程走的是同一个
``LocalStore.ensure_block``，同块并发请求会被合并。
后台任务失败不会杀死线程：错误被记录，字节保留为 partial，可重新提交。
"""

from __future__ import annotations

import heapq
import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .manifest import Manifest


@dataclass(order=True)
class _Job:
    priority: int
    seq: int
    version_id: str = field(compare=False)
    index: int = field(compare=False)


@dataclass
class PrefetchStatus:
    done: int
    failed: int
    pending: int
    finished: bool
    errors: List[Tuple[int, str]]


class PrefetchScheduler:
    """单线程后台预取器，可同时服务多个版本。"""

    _HOT_BASE = 0
    _NORMAL_BASE = 1_000_000

    def __init__(self, store, name: str = "prefetch"):
        self.store = store
        self._queue: List[_Job] = []
        self._cond = threading.Condition()
        self._seq = 0
        self._thread: Optional[threading.Thread] = None
        self._stopping = threading.Event()
        self._name = name
        # (version_id, index) 去重集合：已入队或已完成
        self._seen: set = set()
        self._done: set = set()
        self._errors: List[Tuple[Tuple[str, int], BaseException]] = []
        self._manifests: Dict[str, Manifest] = {}
        self._active: Optional[Tuple[str, int]] = None

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    def start(self) -> "PrefetchScheduler":
        if self._thread is not None and self._thread.is_alive():
            return self
        self._stopping.clear()
        self._thread = threading.Thread(target=self._run, name=self._name, daemon=True)
        self._thread.start()
        return self

    def shutdown(self, wait: bool = True) -> None:
        self._stopping.set()
        with self._cond:
            self._cond.notify_all()
        if wait and self._thread is not None:
            self._thread.join()
        self._thread = None

    def __enter__(self) -> "PrefetchScheduler":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.shutdown()

    # ------------------------------------------------------------------ #
    # 任务提交
    # ------------------------------------------------------------------ #
    def submit(self, manifest: Manifest, index: int, hot: bool = False) -> bool:
        """提交一个块；已提交/已完成返回 False。"""
        with self._cond:
            return self._submit_locked(manifest, index, hot)

    def _submit_locked(
        self, manifest: Manifest, index: int, hot: bool = False
    ) -> bool:
        key = (manifest.version_id, index)
        if key in self._seen:
            return False
        self._seen.add(key)
        self._manifests[manifest.version_id] = manifest
        base = self._HOT_BASE if hot else self._NORMAL_BASE
        heapq.heappush(
            self._queue,
            _Job(base + index, self._seq, manifest.version_id, index),
        )
        self._seq += 1
        self._cond.notify()
        return True

    def submit_remaining(
        self, manifest: Manifest, hot_indices=()
    ) -> int:
        """把版本中所有未 verified 的块排队，返回新入队数量。"""
        hot = set(hot_indices)
        n = 0
        for i in self.store.missing_blocks(manifest):
            if self.submit(manifest, i, hot=i in hot):
                n += 1
        return n

    def resubmit_failed(self, manifest: Manifest) -> int:
        """把上次失败的块重新排队（partial 会从断点续传）。

        清状态与重新入队在同一把条件锁内原子完成，等待者不会在中间
        状态观察到“版本已排空”而提前返回。
        """
        keys = {
            (manifest.version_id, i) for i in range(len(manifest.blocks))
        }
        with self._cond:
            failed_keys = [k for k, _e in self._errors if k in keys]
            n = 0
            for k in failed_keys:
                self._errors = [e for e in self._errors if e[0] != k]
                # 同时移出 _seen 与 _done，重新入队才会真正生效
                self._seen.discard(k)
                self._done.discard(k)
                if self._submit_locked(manifest, k[1]):
                    n += 1
            return n

    # ------------------------------------------------------------------ #
    # 等待与状态
    # ------------------------------------------------------------------ #
    def wait_all(
        self, manifest: Manifest, timeout: Optional[float] = None
    ) -> bool:
        """等待该版本所有已入队块处理完（成功或失败都算）。"""
        end = None if timeout is None else time.monotonic() + timeout
        with self._cond:
            while self._version_busy_locked(manifest.version_id):
                remaining = None
                if end is not None:
                    remaining = max(0.0, end - time.monotonic())
                    if remaining == 0.0:
                        return False
                # 谓词式等待：notify 早于 wait 的信号不会丢失
                self._cond.wait_for(
                    lambda: not self._version_busy_locked(manifest.version_id)
                    or self._stopping.is_set(),
                    timeout=remaining,
                )
                if self._stopping.is_set():
                    return not self._version_busy_locked(manifest.version_id)
            return True

    def wait_idle(self, timeout: Optional[float] = None) -> bool:
        """等待整个队列排空（所有版本）。"""
        with self._cond:
            return self._cond.wait_for(
                lambda: (not self._queue and self._active is None)
                or self._stopping.is_set(),
                timeout=timeout,
            )

    def _version_busy_locked(self, version_id: str) -> bool:
        if self._active is not None and self._active[0] == version_id:
            return True
        return any(job.version_id == version_id for job in self._queue)

    def status(self, manifest: Manifest) -> PrefetchStatus:
        keys = {
            (manifest.version_id, i) for i in range(len(manifest.blocks))
        }
        with self._cond:
            done = len(keys & self._done)
            pending = len({k for k in self._seen if k in keys} - self._done)
            errors = [
                (i, repr(e))
                for (vid, i), e in self._errors
                if vid == manifest.version_id
            ]
            return PrefetchStatus(
                done=done,
                failed=len(errors),
                pending=pending,
                finished=pending == 0 and not (
                    self._active is not None
                    and self._active[0] == manifest.version_id
                ),
                errors=errors,
            )

    # ------------------------------------------------------------------ #
    # 工作线程
    # ------------------------------------------------------------------ #
    def _run(self) -> None:
        while not self._stopping.is_set():
            with self._cond:
                # 谓词式等待，杜绝 notify 早于 wait 的信号丢失
                self._cond.wait_for(
                    lambda: bool(self._queue) or self._stopping.is_set()
                )
                if self._stopping.is_set():
                    return
                # _active 置位即表示忙碌，wait_idle 的谓词据此判断
                job = heapq.heappop(self._queue)
                self._active = (job.version_id, job.index)
                manifest = self._manifests[job.version_id]
            try:
                self.store.ensure_block(manifest, job.index)
            except BaseException as exc:
                # 后台失败不杀线程；本地 partial 保留，等待 resubmit
                with self._cond:
                    self._errors.append(((job.version_id, job.index), exc))
            finally:
                with self._cond:
                    self._done.add((job.version_id, job.index))
                    self._active = None
                    self._cond.notify_all()
