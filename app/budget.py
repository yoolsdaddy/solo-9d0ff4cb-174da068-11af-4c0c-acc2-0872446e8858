"""每分钟录入预算（三个分片共享的单实例内存预算）。

规则（需求口径）：
- 按服务收到录入请求时的 UTC 分钟计数，每分钟一个独立预算窗口；
- 每分钟总名额 total，其中 reserved 个预留给 critical：
  * 普通告警最多占 total - reserved 个名额；
  * critical 告警可用全部剩余名额（普通告警用剩的 + 预留名额），总名额仍是硬上限；
- 名额分两种状态：在途（reserved，写入尚未出结果）与已提交（committed）；
- 已提交记录把可用名额耗尽 -> 立即返回 429；
  若名额只被在途写入占用 -> 在条件变量上等待，等写入结果明确后再决定；
- 写入失败（含 409 冲突等）归还名额，写入成功才转为已提交；
- 服务重启后同一分钟已用名额仍有效：启动时从三个分片的已提交数据重放计数
  （只统计带 ingest_minute 标记、即启用预算后录入的行）；
- 有名额时不同分片可并行录入：预算层不与分片写锁互斥，仅在预算窗口内做计数。
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

CRITICAL_LEVEL = "critical"


def current_utc_minute(now: float | None = None) -> int:
    """服务收到请求时刻的 UTC 分钟编号（Unix epoch 分钟）。"""
    if now is None:
        now = time.time()
    return int(now // 60)


def is_critical(level: str) -> bool:
    return level.strip().lower() == CRITICAL_LEVEL


class BudgetRejected(Exception):
    """该分钟可用名额已被已提交记录耗尽（对应 HTTP 429）。"""

    def __init__(self, minute: int, level: str, normal_used: int, critical_used: int,
                 total: int, reserved: int) -> None:
        self.minute = minute
        self.level = level
        self.normal_used = normal_used
        self.critical_used = critical_used
        self.total = total
        self.reserved = reserved
        # 距下一个 UTC 分钟整的秒数，用于 Retry-After
        self.retry_after = 60 - int(time.time() % 60)
        super().__init__(
            f"UTC 分钟 {minute} 名额耗尽：level={level}，"
            f"普通已用 {normal_used}/{total - reserved}，critical 已用 {critical_used}，"
            f"总名额 {total}"
        )


@dataclass
class MinuteBudget:
    minute: int
    total: int
    reserved: int
    # 已提交（写入成功）计数
    normal_committed: int = 0
    critical_committed: int = 0
    # 在途（已预留名额、写入结果未明）计数
    normal_inflight: int = 0
    critical_inflight: int = 0

    @property
    def normal_cap(self) -> int:
        return max(self.total - self.reserved, 0)

    def _normal_full(self) -> bool:
        return self.normal_committed + self.normal_inflight >= self.normal_cap

    def _total_full(self) -> bool:
        used = (
            self.normal_committed + self.normal_inflight
            + self.critical_committed + self.critical_inflight
        )
        return used >= self.total

    def can_admit(self, critical: bool) -> bool:
        if critical:
            # 普通与 critical 合计不得超过总名额；普通的在途也算占用
            return not self._total_full()
        return not self._normal_full()

    def committed_exhausted(self, critical: bool) -> bool:
        """仅看已提交计数是否已把该类告警的可用名额耗尽（在途不触发 429）。"""
        if critical:
            committed_total = self.normal_committed + self.critical_committed
            return committed_total >= self.total
        return self.normal_committed >= self.normal_cap

    def reserve(self, critical: bool) -> None:
        if critical:
            self.critical_inflight += 1
        else:
            self.normal_inflight += 1

    def release(self, critical: bool) -> None:
        if critical:
            self.critical_inflight = max(self.critical_inflight - 1, 0)
        else:
            self.normal_inflight = max(self.normal_inflight - 1, 0)

    def commit(self, critical: bool) -> None:
        # 写入成功：在途 -> 已提交
        self.release(critical)
        if critical:
            self.critical_committed += 1
        else:
            self.normal_committed += 1

    def snapshot(self) -> dict:
        return {
            "minute": self.minute,
            "total": self.total,
            "reserved_critical": self.reserved,
            "normal_cap": self.normal_cap,
            "normal_committed": self.normal_committed,
            "critical_committed": self.critical_committed,
            "normal_inflight": self.normal_inflight,
            "critical_inflight": self.critical_inflight,
            "normal_remaining": max(
                self.normal_cap - self.normal_committed - self.normal_inflight, 0
            ),
            "total_remaining": max(
                self.total
                - self.normal_committed - self.normal_inflight
                - self.critical_committed - self.critical_inflight,
                0,
            ),
        }


class BudgetManager:
    """单实例进程内的每分钟预算；持久化靠分片数据 + 启动重放。"""

    def __init__(self, total_per_minute: int, reserved_critical: int) -> None:
        if total_per_minute < 1:
            raise ValueError("每分钟总名额必须 >= 1")
        if not 0 <= reserved_critical <= total_per_minute:
            raise ValueError("critical 预留名额必须满足 0 <= reserved <= total")
        self.total = total_per_minute
        self.reserved = reserved_critical
        # 条件变量懒初始化：绑定到首次使用它的事件循环。
        # 服务进程内只有一个 uvicorn 事件循环；测试里多次 asyncio.run 会换循环，
        # 旧循环已关闭时重新绑定（旧循环上不可能还有存活的等待者）。
        self._cond: asyncio.Condition | None = None
        self._cond_loop: asyncio.AbstractEventLoop | None = None
        # 只保留最近两个分钟窗口，旧窗口惰性清理
        self._minutes: dict[int, MinuteBudget] = {}

    def _cv(self) -> asyncio.Condition:
        loop = asyncio.get_running_loop()
        if self._cond is None or self._cond_loop is not loop:
            self._cond = asyncio.Condition()
            self._cond_loop = loop
        return self._cond

    def _get_or_create(self, minute: int) -> MinuteBudget:
        mb = self._minutes.get(minute)
        if mb is None:
            mb = MinuteBudget(minute=minute, total=self.total, reserved=self.reserved)
            self._minutes[minute] = mb
            stale = [m for m in self._minutes if m < minute - 1]
            for m in stale:
                self._minutes.pop(m, None)
        return mb

    async def acquire(self, minute: int, critical: bool) -> None:
        """预留一个名额；已提交耗尽抛 BudgetRejected，在途占用则等待结果明确。"""
        cond = self._cv()
        async with cond:
            mb = self._get_or_create(minute)
            while not mb.can_admit(critical):
                # 名额被在途写入占用：等写入结果（commit/release 会唤醒）
                if mb.committed_exhausted(critical):
                    raise BudgetRejected(
                        minute,
                        CRITICAL_LEVEL if critical else "normal",
                        mb.normal_committed,
                        mb.critical_committed,
                        self.total,
                        self.reserved,
                    )
                await cond.wait()
                # 等待期间分钟可能已滚动，按请求自带的 minute 重新取窗口
                mb = self._get_or_create(minute)
            mb.reserve(critical)

    async def release(self, minute: int, critical: bool) -> None:
        """写入失败：归还在途名额并唤醒等待者。"""
        cond = self._cv()
        async with cond:
            self._get_or_create(minute).release(critical)
            cond.notify_all()

    async def commit(self, minute: int, critical: bool) -> None:
        """写入成功：在途名额转为已提交并唤醒等待者。"""
        cond = self._cv()
        async with cond:
            self._get_or_create(minute).commit(critical)
            cond.notify_all()

    def replay(self, counts: dict[int, tuple[int, int]]) -> None:
        """启动重放：{minute: (普通已提交数, critical 已提交数)}，来自三个分片统计。"""
        for minute, (normal, crit) in counts.items():
            mb = self._get_or_create(minute)
            mb.normal_committed += normal
            mb.critical_committed += crit

    async def status(self) -> dict:
        minute = current_utc_minute()
        cond = self._cv()
        async with cond:
            mb = self._get_or_create(minute)
            return mb.snapshot()
