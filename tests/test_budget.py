"""每分钟录入预算测试：争用、写入失败归还、重启重放、分钟滚动、HTTP 429。"""
from __future__ import annotations

import asyncio
import os
import tempfile
import time

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

_TMP = tempfile.mkdtemp(prefix="alert-budget-db-")
os.environ.setdefault("ALERT_DB_DIR", _TMP)
os.environ["ALERT_SHARD_DELAYS"] = "0,0,0"
os.environ["ALERT_BUDGET_ENABLED"] = "true"
os.environ["ALERT_BUDGET_TOTAL_PER_MINUTE"] = "10"
os.environ["ALERT_BUDGET_RESERVED_CRITICAL"] = "4"

from app.budget import BudgetManager, BudgetRejected, current_utc_minute, is_critical  # noqa: E402
from app.config import settings  # noqa: E402
from app.main import ShardRegistry, app  # noqa: E402
from app.models import AppendRequest  # noqa: E402


def _req(alert_id: str, level: str = "info", ts: float = 1000.0) -> AppendRequest:
    return AppendRequest(id=alert_id, timestamp=ts, level=level, source="t", message="m")


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def db_dir(tmp_path):
    # settings 是 frozen dataclass，绕过冻结把库目录指到本测试独占的临时目录
    old = settings.db_dir
    object.__setattr__(settings, "db_dir", str(tmp_path))
    yield str(tmp_path)
    object.__setattr__(settings, "db_dir", old)


@pytest.fixture()
def registry(db_dir):
    # 小预算便于打满：总名额 6，critical 预留 2 -> 普通上限 4
    reg = ShardRegistry(budget=BudgetManager(total_per_minute=6, reserved_critical=2))
    yield reg
    _run(reg.close())


# ---------------------------------------------------------------- 基础规则


def test_normal_cap_and_critical_takes_remaining(registry):
    minute = current_utc_minute()
    # 普通告警跨 3 个分片录入 4 条（=6-2）全部成功
    for i in range(4):
        r = _run(registry.append(i % 3, _req(f"n-{i}")))
        assert r["stored"] is True

    # 第 5 条普通告警：已提交耗尽普通名额 -> 429
    with pytest.raises(HTTPException) as ei:
        _run(registry.append(0, _req("n-over")))
    assert ei.value.status_code == 429
    assert ei.value.headers["Retry-After"].isdigit()

    # critical 仍可用剩余总名额（已用 4，剩 2）
    _run(registry.append(0, _req("c-1", level="critical")))
    _run(registry.append(1, _req("c-2", level="CRITICAL")))  # 大小写不敏感
    with pytest.raises(HTTPException) as ei:
        _run(registry.append(2, _req("c-3", level="critical")))
    assert ei.value.status_code == 429

    # 分片落库的分钟标记与预算计数一致
    n_total = c_total = 0
    for shard in registry.shards:
        n, c = shard.count_ingested(minute)
        n_total += n
        c_total += c
    assert (n_total, c_total) == (4, 2)
    assert is_critical(" Critical ")


def test_critical_alone_can_use_full_total(registry):
    # 普通告警闲置时，critical 可以用满全部 6 个总名额
    for i in range(6):
        _run(registry.append(i % 3, _req(f"c-{i}", level="critical")))
    with pytest.raises(HTTPException) as ei:
        _run(registry.append(0, _req("c-over", level="critical")))
    assert ei.value.status_code == 429


# ---------------------------------------------------------------- 写入失败归还


def test_failed_write_returns_quota(registry):
    _run(registry.append(0, _req("dup-1")))
    # 冲突写入失败（409），名额必须归还
    with pytest.raises(HTTPException) as ei:
        _run(registry.append(0, _req("dup-1", ts=2000.0)))
    assert ei.value.status_code == 409

    status = _run(registry.budget.status())
    assert status["normal_inflight"] == 0
    assert status["normal_committed"] == 1

    # 归还后普通名额仍可继续用到上限 4
    for i in range(3):
        _run(registry.append(1, _req(f"after-{i}")))
    with pytest.raises(HTTPException) as ei:
        _run(registry.append(1, _req("after-over")))
    assert ei.value.status_code == 429


# ---------------------------------------------------------------- 在途等待语义


def test_inflight_occupancy_waits_then_admits():
    bm = BudgetManager(total_per_minute=6, reserved_critical=2)
    minute = current_utc_minute()

    async def scenario():
        # 4 个普通名额全部在途（写入结果未明）
        for _ in range(4):
            await bm.acquire(minute, critical=False)

        # 第 5 个请求不能 429（只是在途占用），应挂起等待
        waiter = asyncio.create_task(bm.acquire(minute, critical=False))
        await asyncio.sleep(0.05)
        assert not waiter.done()

        # 一个在途写入失败归还名额 -> 等待者拿到名额（在途数回到 4）
        await bm.release(minute, critical=False)
        await asyncio.wait_for(waiter, timeout=1.0)
        # 等待者自己的写入也失败 -> 名额再次归还（在途数降回 3）
        await bm.release(minute, critical=False)

        # 剩余在途全部提交成功（4 次 commit 后普通名额被已提交耗尽）
        for _ in range(4):
            await bm.commit(minute, critical=False)

        # 新请求立即收到 429，而不是挂起
        rejected = asyncio.create_task(bm.acquire(minute, critical=False))
        with pytest.raises(BudgetRejected):
            await rejected

    _run(scenario())


# ---------------------------------------------------------------- 并发争用


def test_concurrent_contention_never_over_admits(registry):
    async def fire():
        results = await asyncio.gather(
            *[registry.append(i % 3, _req(f"cc-{i:02d}")) for i in range(20)],
            return_exceptions=True,
        )
        ok = sum(1 for r in results if not isinstance(r, Exception))
        limited = sum(
            1 for r in results if isinstance(r, HTTPException) and r.status_code == 429
        )
        return ok, limited

    ok, limited = _run(fire())
    assert ok == 4          # 普通上限 6-2=4，绝不超发
    assert limited == 16

    async def fire_critical():
        results = await asyncio.gather(
            *[
                registry.append(i % 3, _req(f"ccc-{i:02d}", level="critical"))
                for i in range(20)
            ],
            return_exceptions=True,
        )
        ok = sum(1 for r in results if not isinstance(r, Exception))
        limited = sum(
            1 for r in results if isinstance(r, HTTPException) and r.status_code == 429
        )
        return ok, limited

    ok, limited = _run(fire_critical())
    assert ok == 2          # 总名额 6 已被普通占 4，critical 只剩 2
    assert limited == 18


def test_different_shards_admit_in_parallel(registry):
    # 分片 0 的写入人为阻塞，分片 1 的录入不应被预算/分片锁拖住
    registry.shards[0].append = lambda *a, **k: time.sleep(0.3)

    async def scenario():
        t0 = time.monotonic()
        await asyncio.gather(
            registry.append(0, _req("par-0")),
            registry.append(1, _req("par-1")),
        )
        return time.monotonic() - t0

    elapsed = _run(scenario())
    assert elapsed < 0.5, "不同分片有名额时应当并行，而不是串行排队"


# ---------------------------------------------------------------- 重启重放


def test_restart_keeps_used_quota_within_same_minute(db_dir):
    reg = ShardRegistry(budget=BudgetManager(total_per_minute=6, reserved_critical=2))
    for i in range(4):
        _run(reg.append(i % 3, _req(f"old-n-{i}")))
    _run(reg.append(0, _req("old-c-1", level="critical")))

    # 模拟启用预算前的历史数据：ingest_minute 为 NULL
    reg.shards[1].append("legacy-1", 1.0, "info", "t", "启用预算前", ingest_minute=None)
    _run(reg.close())

    # 新进程：新建预算管理器并从分片已提交数据重放
    reg2 = ShardRegistry(budget=BudgetManager(total_per_minute=6, reserved_critical=2))
    reg2.replay_budget()
    try:
        # 普通名额（4/4）重启后仍然耗尽
        with pytest.raises(HTTPException) as ei:
            _run(reg2.append(0, _req("new-n")))
        assert ei.value.status_code == 429
        # 总名额已用 5，critical 仅剩 1
        _run(reg2.append(0, _req("new-c", level="critical")))
        with pytest.raises(HTTPException) as ei:
            _run(reg2.append(0, _req("new-c-over", level="critical")))
        assert ei.value.status_code == 429

        # 启用预算前的告警不占名额（ingest_minute 为 NULL，统计不计数）且照常可查
        row = reg2.shards[1]._write_conn.execute(
            "SELECT id, ingest_minute FROM alerts WHERE id = 'legacy-1'"
        ).fetchone()
        assert row is not None and row["ingest_minute"] is None
        snap = reg2.shards[1].open_snapshot()
        try:
            ids = {r["id"] for r in snap.read_batch(None).rows}
            assert "legacy-1" in ids
        finally:
            snap.close()
    finally:
        _run(reg2.close())


# ---------------------------------------------------------------- 分钟滚动


def test_minute_rollover_resets_budget():
    bm = BudgetManager(total_per_minute=6, reserved_critical=2)
    m = current_utc_minute()

    async def scenario():
        for _ in range(4):
            await bm.acquire(m, critical=False)
            await bm.commit(m, critical=False)
        with pytest.raises(BudgetRejected):
            await bm.acquire(m, critical=False)
        # 下一分钟是全新窗口
        await bm.acquire(m + 1, critical=False)
        snap = await bm.status()
        assert snap["minute"] == m
        assert snap["normal_committed"] == 4

    _run(scenario())


# ---------------------------------------------------------------- 预算关闭


def test_disabled_budget_never_limits(db_dir):
    reg = ShardRegistry(budget=None)
    try:
        for i in range(15):  # 远超上限 4
            _run(reg.append(i % 3, _req(f"free-{i:02d}")))
        minute = current_utc_minute()
        # 关闭预算时落库不带分钟标记，因此不占名额
        assert all(s.count_ingested(minute) == (0, 0) for s in reg.shards)
    finally:
        _run(reg.close())


# ---------------------------------------------------------------- HTTP 层


def test_http_429_and_budget_endpoint(db_dir):
    import app.main as main_mod

    saved = main_mod.registry
    reg = ShardRegistry(budget=BudgetManager(total_per_minute=6, reserved_critical=2))
    main_mod.registry = reg
    # 不进入 TestClient 上下文：避免 lifespan 用环境变量另建一个注册表把它覆盖
    client = TestClient(app)
    try:
        for i in range(4):
            r = client.post(f"/alerts/{i % 3}", json={
                "id": f"http-n-{i}", "timestamp": 100.0 + i,
                "level": "info", "source": "t", "message": "m"})
            assert r.status_code == 200

        r = client.post("/alerts/0", json={
            "id": "http-n-over", "timestamp": 200.0,
            "level": "info", "source": "t", "message": "m"})
        assert r.status_code == 429
        assert "Retry-After" in r.headers
        assert r.json()["detail"]["minute"] == current_utc_minute()

        # /auto 走同一套规则
        r = client.post("/alerts/0/auto", params={"level": "critical", "message": "x"})
        assert r.status_code == 200
        # 普通已占 4、critical 已占 1，总名额只剩 1：补满后下一条必 429
        r = client.post("/alerts/0/auto", params={"level": "critical"})
        assert r.status_code == 200
        r = client.post("/alerts/0/auto", params={"level": "critical"})
        assert r.status_code == 429

        status = client.get("/budget").json()
        assert status["enabled"] is True
        assert status["total"] == 6
        assert status["reserved_critical"] == 2
        assert status["normal_cap"] == 4
        assert status["normal_committed"] == 4
        assert status["total_remaining"] == 0
    finally:
        main_mod.registry = saved
        _run(reg.close())
