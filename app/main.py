"""FastAPI 入口：告警录入、分片查询、补报测试。"""
from __future__ import annotations

import asyncio
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
import sqlite3

from .budget import BudgetManager, BudgetRejected, current_utc_minute, is_critical
from .config import settings, shard_delay
from .merge import merge_latest
from .models import AlertOut, AppendRequest, Blocker, BudgetStatus, LatestResponse, ShardStat
from .shard import Shard, ShardSnapshot


class ShardRegistry:
    def __init__(self, budget: BudgetManager | None = None) -> None:
        self.shards = [Shard(i) for i in range(settings.shard_count)]
        # 串行化同分片写入；快照读走独立连接，不受影响。
        # 锁懒创建并按事件循环绑定：服务进程内只有一个 uvicorn 循环；
        # 测试多次 asyncio.run 换循环时，旧循环已关闭，重新创建即可。
        self._write_locks: list[asyncio.Lock | None] = [
            None for _ in self.shards
        ]
        # 三个分片共享同一份每分钟预算；None 表示不启用预算
        self.budget = budget

    def _lock(self, shard_id: int) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._write_locks[shard_id]
        if lock is None or getattr(lock, "_bound_loop", None) is not loop:
            lock = asyncio.Lock()
            # 记录绑定关系（asyncio 原语自身不暴露循环属性）
            object.__setattr__(lock, "_bound_loop", loop)
            self._write_locks[shard_id] = lock
        return lock

    def replay_budget(self) -> None:
        """服务启动：从三个分片的已提交数据重放当前/上一 UTC 分钟的已用名额。

        只统计带 ingest_minute 标记的行——启用预算前录入的告警该列为 NULL，
        照常可查且不占名额。重启后同一分钟已用的名额因此仍然有效。
        """
        if self.budget is None:
            return
        this_minute = current_utc_minute()
        counts: dict[int, tuple[int, int]] = {}
        for shard in self.shards:
            for minute in (this_minute - 1, this_minute):
                normal, crit = shard.count_ingested(minute)
                if normal or crit:
                    old = counts.get(minute, (0, 0))
                    counts[minute] = (old[0] + normal, old[1] + crit)
        self.budget.replay(counts)

    async def append(self, shard_id: int, req: AppendRequest) -> dict:
        if not 0 <= shard_id < len(self.shards):
            raise HTTPException(status_code=404, detail=f"分片 {shard_id} 不存在")
        # 预算按服务收到请求时的 UTC 分钟计数（在任何等待之前取定）
        minute = current_utc_minute()
        critical = is_critical(req.level)
        budget = self.budget
        if budget is not None:
            try:
                # 已提交耗尽 -> 429；只被在途占用 -> 在条件变量上等写入结果明确
                await budget.acquire(minute, critical)
            except BudgetRejected as exc:
                raise HTTPException(
                    status_code=429,
                    detail={
                        "reason": "本分钟录入名额已被已提交告警耗尽",
                        "minute": exc.minute,
                        "level": exc.level,
                        "normal_used": exc.normal_used,
                        "critical_used": exc.critical_used,
                        "total_per_minute": exc.total,
                        "reserved_critical": exc.reserved,
                    },
                    headers={"Retry-After": str(exc.retry_after)},
                ) from exc

        lock = self._lock(shard_id)
        loop = asyncio.get_running_loop()
        try:
            async with lock:
                try:
                    await loop.run_in_executor(
                        None,
                        lambda: self.shards[shard_id].append(
                            req.id, req.timestamp, req.level, req.source, req.message,
                            ingest_minute=minute if budget is not None else None,
                        ),
                    )
                except sqlite3.IntegrityError as exc:
                    raise HTTPException(status_code=409, detail=f"告警编号已存在: {req.id}") from exc
        except BaseException:
            # 写入失败（含 409 冲突、执行器异常、客户端取消）：归还在途名额
            if budget is not None:
                await budget.release(minute, critical)
            raise
        if budget is not None:
            await budget.commit(minute, critical)
        return {"stored": True, "shard": shard_id, "id": req.id}

    def open_snapshots(self) -> list[ShardSnapshot]:
        return [s.open_snapshot() for s in self.shards]

    async def close(self) -> None:
        for shard in self.shards:
            await asyncio.get_running_loop().run_in_executor(None, shard.close)


registry: ShardRegistry | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global registry
    budget = (
        BudgetManager(settings.budget_total_per_minute, settings.budget_reserved_critical)
        if settings.budget_enabled
        else None
    )
    registry = ShardRegistry(budget=budget)
    # 重启后同一分钟已用名额仍有效：从分片已提交数据重放预算计数
    registry.replay_budget()
    try:
        yield
    finally:
        assert registry is not None
        await registry.close()


app = FastAPI(
    title="分片告警查询服务",
    description=(
        "三个分片各持一份只追加 SQLite 库。查询只看开始时已提交的告警，"
        "按 (timestamp, id) 倒序合并；分片先给最新排序键再给明细，每批最多 20 条；"
        "确认前 N 条立即返回，超时返回最长有序前缀并指出阻塞分片。\n\n"
        "录入预算（三个分片共享，按收到请求的 UTC 分钟计数）：普通告警最多占"
        " 总名额-预留名额，critical 可用全部剩余名额；已提交耗尽返回 429，"
        "在途写入占用则等写入结果明确；写入失败归还名额，重启后同分钟已用名额仍有效。"
    ),
    version="1.1.0",
    lifespan=lifespan,
)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "shards": settings.shard_count}


@app.get("/budget", response_model=BudgetStatus, summary="查看当前 UTC 分钟的录入预算用量")
async def budget_status() -> BudgetStatus:
    assert registry is not None
    if registry.budget is None:
        return BudgetStatus(
            enabled=False,
            minute=current_utc_minute(),
            total=0,
            reserved_critical=0,
            normal_cap=0,
            normal_committed=0,
            critical_committed=0,
            normal_inflight=0,
            critical_inflight=0,
            normal_remaining=0,
            total_remaining=0,
        )
    return BudgetStatus(enabled=True, **await registry.budget.status())


@app.post(
    "/alerts/{shard_id}",
    summary="向指定分片录入（追加）一条告警",
    responses={429: {"description": "本 UTC 分钟可用名额已被已提交告警耗尽（Retry-After 给出下一分钟等待秒数）"}},
)
async def append_alert(shard_id: int, req: AppendRequest) -> dict:
    assert registry is not None
    result = await registry.append(shard_id, req)
    return result


@app.post(
    "/alerts/{shard_id}/auto",
    summary="自动生成编号并追加一条告警（便于 /docs 补报测试）",
    responses={429: {"description": "本 UTC 分钟可用名额已被已提交告警耗尽（Retry-After 给出下一分钟等待秒数）"}},
)
async def append_auto(
    shard_id: int,
    timestamp: float | None = Query(None, description="缺省取服务器当前时间"),
    level: str = Query("info"),
    source: str = Query("manual"),
    message: str = Query(""),
) -> dict:
    assert registry is not None
    req = AppendRequest(
        id=str(uuid.uuid4()),
        timestamp=time.time() if timestamp is None else timestamp,
        level=level,
        source=source,
        message=message,
    )
    return await registry.append(shard_id, req)


@app.get(
    "/alerts/latest",
    response_model=LatestResponse,
    summary="查询三个分片合并后的最近 N 条告警",
)
async def latest_alerts(
    n: int = Query(..., ge=1, le=10_000, description="需要的条数"),
    timeout: float = Query(
        ..., gt=0, le=120, description="查询时限（秒），到时未补齐则返回有序前缀"
    ),
) -> LatestResponse:
    assert registry is not None
    snapshots = registry.open_snapshots()
    try:
        result = await merge_latest(snapshots, n=n, timeout=timeout)
    finally:
        for snap in snapshots:
            snap.close()

    alerts = [
        AlertOut(
            id=row["id"],
            timestamp=row["timestamp"],
            shard=row["shard"],
            level=row["level"],
            source=row["source"],
            message=row["message"],
        )
        for row in result.alerts
    ]
    stats = [
        ShardStat(
            shard=rt.shard_id,
            visible_rows=rt.visible_rows,
            head_key=list(rt.head_key) if rt.head_key else None,
            batches_read=rt.snapshot.batches_read,
            delay_seconds=shard_delay(rt.shard_id),
        )
        for rt in result.runtimes
    ]
    return LatestResponse(
        alerts=alerts,
        count=len(alerts),
        requested_n=n,
        complete=result.complete,
        status=result.status,
        timed_out=result.status == "timeout",
        elapsed_ms=result.elapsed * 1000,
        snapshot_at=result.snapshot_at,
        shards=stats,
        blockers=[Blocker(**b) for b in result.blockers],
        batch_size=settings.batch_size,
    )
