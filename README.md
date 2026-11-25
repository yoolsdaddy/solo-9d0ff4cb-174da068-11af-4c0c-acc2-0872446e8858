# 分片告警合并查询服务

值班员排障时从三个告警分片查询最近 N 条告警的 FastAPI 服务。三个分片各持一份
**只追加**的 SQLite 库；查询只看查询开始时已提交的数据，按
`(timestamp, id)` 倒序跨分片合并，并在给定查询时限内尽早返回。

服务还带有**每分钟录入预算**：普通告警刷屏打满普通名额时，critical 严重告警
仍有预留名额可以录入，三个分片共享同一份按 UTC 分钟计数的预算。

## 1. 需求与实现对照

### 1.1 查询合并（原有能力）

| 需求 | 实现 |
| --- | --- |
| FastAPI 接收 N 和查询时限 | `GET /alerts/latest?n=&timeout=`，参数经 Pydantic 校验（n≥1，timeout>0） |
| 三个分片各一份 SQLite、只追加 | `app/shard.py`，每分片一个 `shard_{i}.db`；写入只有 `INSERT`，重复编号返回 409 |
| 只看查询开始时已提交的告警 | 每个查询用独立连接开启只读事务并立即发一次 SELECT，把 WAL 读快照钉在开始时刻；查询中的补报对本查询不可见 |
| 按时间和唯一编号倒序合并 | 排序键 `(timestamp DESC, id DESC)`，同时间戳由 id 决胜 |
| 分片先给最新排序键，再给明细 | 合并第一阶段并行 `head()` 取各分片最新 key；第二阶段才按需读明细 |
| 每批最多读 20 条 | `ALERT_BATCH_SIZE=20`，`read_batch` 以行值游标 `(timestamp,id) < cursor` 翻批 |
| 确认前 N 条立即返回 | 惰性 k 路归并：只有“全局最大上界”属主缓冲为空时才读批；确认够 N 条立刻返回，较旧分片明细不读 |
| 读完仍不足 N 返回全部 | 全部分片耗尽返回 `status=exhausted` 和全部可见告警 |
| 到时补不齐返回最长有序前缀并指出阻塞分片 | `status=timeout`、`complete=false`，`blockers` 给出分片号、阶段（head/batch）、原因、耗时 |
| Docker Compose 启动，/docs 录入查询 | `Dockerfile` + `docker-compose.yml`；启动后访问 `http://localhost:8000/docs` |
| 样例可给明细读取加延迟 | `ALERT_SHARD_DELAYS="0,0,0.4"`，延迟在 asyncio 层、可被时限即时取消（只加在明细批次，head 不延迟） |

### 1.2 每分钟录入预算（本次新增，`app/budget.py` + `app/main.py`）

| 需求 | 实现 |
| --- | --- |
| 每分钟总名额 + critical 预留数，三个分片共用 | `ALERT_BUDGET_TOTAL_PER_MINUTE`（默认 1000）与 `ALERT_BUDGET_RESERVED_CRITICAL`（默认 100），compose 演示值 10/4；预算对象在进程内单例，不分分片 |
| 按服务收到录入请求时的 UTC 分钟计数 | `current_utc_minute()=int(time.time()//60)`，在任何等待之前取定并随写入落库 |
| 普通告警最多占 总名额-预留数 | 普通上限 `normal_cap=total-reserved`，超了返回 429 |
| critical 可用全部剩余名额 | critical 只受总名额硬上限约束，普通用剩的 + 预留名额都能用（critical 判定大小写不敏感） |
| 已提交记录用完名额返回 429 | `committed_exhausted()` 只看已提交计数；429 带分钟/用量明细与 `Retry-After` |
| 名额只被在途写入占用时等结果明确 | 预算区分在途/已提交计数，在途占满时请求在 asyncio 条件变量上等待，写入 `commit`/`release` 后唤醒再决定 |
| 写入失败归还名额 | 409 冲突、执行器异常、客户端取消都会走 `release()` 归还在途名额，成功才 `commit()` |
| 重启后同一分钟已用名额仍有效 | 落库行带 `ingest_minute` 标记；启动时 `replay_budget()` 从三个分片重放当前/上一分钟的已提交计数 |
| 有名额时不同分片并行录入 | 预算层只做计数不与分片写锁互斥；同分片仍串行，跨分片并行（实测 6 条慢写 2.41s 而非串行 7.2s） |
| 两条录入 API 同一套规则 | 手工 `POST /alerts/{shard_id}` 与 `POST /alerts/{shard_id}/auto` 都走 `registry.append()` 同一入口 |
| 启用预算前的告警照常可查、不占名额 | 旧行 `ingest_minute` 为 NULL（含旧库自动 `ALTER TABLE` 迁移），重放只统计非空行，查询对其完全可见 |
| 可关闭 / 可观察 | `ALERT_BUDGET_ENABLED=false` 关闭（落库不带分钟标记）；`GET /budget` 查看当前分钟已提交/在途/剩余用量 |

### 合并算法要点（`app/merge.py`）

每个分片维护一个“剩余数据严格上界” `upper`：

- `head` 返回的 key 是初始上界；
- 读到一批后，上界是缓冲首条 key；缓冲耗尽但可能还有数据时，上界退化为上一批
  最后一条 key。

每轮取所有活动分片中上界最大的属主：

1. 属主缓冲有数据 → 其首条已被其它分片的上界夹住，**可确认输出**，不需要读任何
   较旧分片；
2. 属主缓冲为空 → 必须先读它的下一批，此时其它分片的行一条都不能提前输出
   （属主下一批可能存在更靠前的行）；
3. 读批前/等待中检查时限，超时即返回已确认的最长有序前缀，并把该属主记入
   `blockers`。

### 快照隔离的关键坑

Python 3.11 的 `sqlite3` 遗留隔离模式下，普通 `SELECT` 运行在 autocommit 中
（`in_transaction=False`），每次读都取最新快照，单独 `BEGIN` 而不立刻读也不会
固定视图。因此 `ShardSnapshot` 必须 **先 `BEGIN`，紧接着执行一次 `SELECT`**，
WAL 读快照才会被钉住（已用最小复现和测试验证）。

## 2. 目录结构

```
app/
  config.py     # 环境变量配置（分片数、库目录、延迟、批大小、默认时限、预算参数）
  shard.py      # SQLite 只追加写入（含 ingest_minute 标记与旧库迁移）+ 只读快照
  budget.py     # 每分钟预算：在途/已提交计数、条件变量等待、429 判定、启动重放
  merge.py      # 惰性 k 路归并、时限控制、阻塞分片识别
  models.py     # 请求/响应模型（含 BudgetStatus）
  main.py       # FastAPI 路由与生命周期（两条录入 API 共用预算入口）
scripts/
  seed.py       # 幂等样例数据（68 条，含同时间戳决胜与慢分片专属新告警）
tests/          # 25 个 pytest：合并、分页、快照隔离、超时、API、查询中补报、预算 10 项
Dockerfile
docker-compose.yml
```

## 3. 启动方式

### Docker Compose（交付主路径）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/docs
```

compose 中分片 2 每批明细读取延迟 0.4s，用于演示超时。数据保存在命名卷
`alert-data`；清空数据：`docker compose down -v`。

compose 同时把预算演示值设为总名额 10、critical 预留 4（普通每分钟最多 6 条），
便于在 /docs 里直接试出 429 与 critical 保留效果。可用环境变量覆盖：

| 变量 | 默认值 | 含义 |
| --- | --- | --- |
| `ALERT_BUDGET_ENABLED` | `true` | 关闭后录入不受限，且落库不带分钟标记（不占名额） |
| `ALERT_BUDGET_TOTAL_PER_MINUTE` | `1000` | 每分钟总名额（三分片共享） |
| `ALERT_BUDGET_RESERVED_CRITICAL` | `100` | 为 critical 预留的名额；要求 0 ≤ 预留 ≤ 总名额 |

### 本地直接运行（无 Docker 环境时的等价方式）

```bash
pip install -r requirements.txt
export ALERT_DB_DIR=./data ALERT_SHARD_DELAYS="0,0,0.4"
export ALERT_BUDGET_TOTAL_PER_MINUTE=10 ALERT_BUDGET_RESERVED_CRITICAL=4
python scripts/seed.py
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 4. /docs 操作说明

1. `POST /alerts/{shard_id}`：手工指定 id 录入；`POST /alerts/{shard_id}/auto`
   自动生成 UUID，适合在 /docs 里做补报实验。两条 API 共用同一套每分钟预算，
   名额耗尽时返回 **429**（响应头带 `Retry-After`，body 给出当前分钟与用量）。
2. `GET /budget`：查看当前 UTC 分钟的总名额、普通上限、普通/critical 的已提交与
   在途计数、剩余名额；预算关闭时返回 `enabled=false`。
3. `GET /alerts/latest`：填 `n`（条数）与 `timeout`（秒）。
4. 响应字段：
   - `alerts` / `count`：已确认的有序结果（超时时为最长有序前缀）；
   - `status`：`complete`（拿满 N）/ `exhausted`（全库不足 N）/ `timeout`；
   - `shards[].head_key`：各分片本次可见的最新排序键；
     `shards[].batches_read`：实际读取的明细批次数（head 不计）；
   - `blockers`：超时场景下挡住后续的分片与阶段。

### 预算状态机（每条录入请求）

```
acquire(分钟, 是否critical)
   ├─ 已提交计数已耗尽该类名额 ───────────────► 429（立即返回，不等待）
   ├─ 名额被在途写入占满 ──► 条件变量等待 ──► 被唤醒后重新判定（429 或获得名额）
   └─ 有名额 ──► 预留（inflight +1）
                  ├─ 写入成功 ──► commit：inflight -1, committed +1
                  └─ 写入失败/取消 ──► release：inflight -1（名额归还）
```

## 5. 自测记录

### 自动化测试（25/25 通过）

```
$ pytest tests/ -q
25 passed in 8.77s
```

其中 `tests/test_budget.py` 10 项覆盖：普通上限与 critical 用剩余名额、
critical 独占可打满总名额、409 失败归还名额、在途占用时等待（失败释放后放行 /
全部提交后 429）、20 并发绝不超发、跨分片并行不互斥、同分钟重启重放、
分钟滚动重置、预算关闭不限流、HTTP 层 429 与 `/budget` 视图。
原有 15 项（合并、分页、快照隔离、超时、API、查询中补报）全部保持通过。

### 真实 HTTP 实测（uvicorn，预算 10/4）

- 基础规则（实例 A）：普通 6 条成功、第 7 条 429（带 `Retry-After` 与用量明细）；
  有名额时重复 id 返回 409 且在途清零、已提交不增加；随后 critical 4 条成功、
  第 5 条 429；启用预算前的 68 条种子数据照常可查且不占名额；`/docs` 200，
  OpenAPI 两条录入接口均标注 429。
- 并发争用（实例 C，写入注入 1.2s 延迟）：6 条普通请求并发，全部在途时**没有**
  误报 429，等写入落定后 6 条全部 200，墙钟 2.41s（串行需约 7.2s，证明跨分片
  并行）；随后普通超限立即 429（0.00s 返回，不被在途拖慢）；5 条 critical 并发
  恰为 4×200 + 1×429；全部落定后在途计数为 0。
- 写入失败归还：409 冲突后 `normal_inflight=0`、已提交数不变，后续名额可继续使用
  （单测 `test_failed_write_returns_quota` 与 HTTP 实测双重验证）。
- 同一分钟内重启：打满 6+4 后杀掉进程、用同一数据目录重启，`/budget` 在**同一
  UTC 分钟**内精确重放为 6 普通 + 4 critical、总剩余 0；重启后普通与 critical
  写入均 429；重启前 10 条告警全部可查。跨分钟后新窗口名额自动重置为 10。
- 旧库迁移：手工构造只有 5 列的旧 schema 库，启动后自动 `ALTER TABLE` 加列，
  旧行 `ingest_minute=NULL`、不被预算统计，迁移后新写入与计数正常。
- `/auto` 冒烟（实例 D，干净库）：6 条 `/auto` 普通录入分散在 3 个分片后第 7 条
  429；critical 保留名额 4 条成功、第 5 条 429；合并查询覆盖三个分片。

### 既有查询能力实测（上一阶段记录，逻辑未改动）

- `n=5,timeout=5`：5 条全部来自分片 2，分片 0/1 `batches_read=0`；
  同时间戳按 id 倒序决胜正确；超时返回最长有序前缀并给出 `blockers`；
  查询进行中的补报对在途查询不可见、对新查询可见；非法参数 422、重复 id 409。

## 6. 未完成项 / 限制

1. **本环境没有 Docker 守护进程**，`docker compose up --build` 未在本机实跑；
   已用同镜像等价的本地 uvicorn 路径完成全部 HTTP 实测，compose 仅做了 YAML
   校验，需在有 Docker 的环境再验证一次。
2. 预算是**单实例进程内**方案：计数存内存、持久性依赖分片数据 + 启动重放，
   符合“Docker Compose 单实例”的前提；若以后多副本水平扩容，需要换成
   Redis/DB 集中计数，当前实现不支持多进程共享在途状态。
3. 重启只能重放**已提交**用量：重启瞬间处于在途的写入本就没有确定结果，
   其名额随进程退出而释放，符合“等写入结果明确后再决定”的语义。
4. 阻塞分片目前报告“全局最大上界属主”这一直接阻塞者；若需要把所有在途未返回
   的分片都列出，可在后续版本扩展（协议上属主才是有序前缀的硬阻塞）。
5. 人工延迟是演示用的同步等待模拟，真实分片应替换为网络/远程 DB 客户端；
   合并引擎与分片接口未耦合，替换 `ShardSnapshot` 实现即可。
6. 未做鉴权与多租户隔离，按内部运维工具假设部署在可信网络。
7. 测试使用 FastAPI `TestClient`（基于 httpx 的同步封装，有一条 starlette
   弃用告警，不影响功能）。
