# 网关慢请求日志查询服务

值班组一次性导出几天的网关慢请求时，所有查询共用一块临时盘。本服务用 FastAPI 接收
「日期范围 + 单次溢写上限」的查询作业，DuckDB 从本地 Parquet 日志取明细、按延迟倒序
返回；每个作业的溢写由 DuckDB 的 `max_temp_directory_size` 硬限制，所有并行作业的
额度合计不超过配置的总量。

## 快速开始（Docker Compose）

```bash
docker compose up --build
```

- `datagen` 服务先跑一次，生成 5 天 × 30 万行样例日志（带 ~1KB 的 payload 列，
  排序时必然溢写）到 `./data/dt=YYYY-MM-DD/logs.parquet`；
- `api` 服务随后在 `http://localhost:8000` 提供 API。

关键配置（compose 的 `environment`，也是 Dockerfile 的 ENV 默认值）：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `TOTAL_SPILL_LIMIT` | `512MB` | 所有并行作业共享的溢写总额度 |
| `DUCKDB_MEMORY_LIMIT` | `128MB` | 每条 DuckDB 连接的内存上限，超过即溢写到临时盘 |
| `SPILL_DIR` / `DATA_DIR` | `/spill` / `/data` | 共享临时盘 / Parquet 日志目录 |
| `DUCKDB_THREADS` | `2` | 每条连接的线程数 |
| `MAX_RESULT_ROWS` | `10000` | 单次返回明细的硬上限 |
| `JOB_TTL_SECONDS` | `3600` | 已完成作业保留时长（0=不过期） |

跑一遍完整演示（正常查询、超额拒绝、并行排队、取消、溢写超限）：

```bash
./scripts/demo.sh http://localhost:8000
```

## API

### 提交查询 `POST /jobs`

```bash
curl -s -X POST http://localhost:8000/jobs \
  -H 'content-type: application/json' \
  -d '{"date_from": "2026-12-01", "date_to": "2026-12-05",
       "max_spill": "400MB", "limit": 20}'
# 202 {"job_id":"1f34ab35a781","status":"queued","max_spill_bytes":419430400}
```

- `max_spill` 为该作业的溢写上限，接受字节数或 `"256MB"` 这类字符串；
  **超过 `TOTAL_SPILL_LIMIT` 直接 422 拒绝**（永远排不到）。
- `limit` 为返回明细条数（按延迟倒序取前 N 条），上限 `MAX_RESULT_ROWS`。

### 查进度 `GET /jobs/{job_id}`

```json
{"job_id":"...","status":"running","progress":0.1,"message":"spill quota granted, ...",
 "max_spill_bytes":419430400,"started_at":"...","error":null,"row_count":null}
```

状态机：`queued`（等额度）→ `running` → `succeeded` / `failed` / `cancelled`。

### 取结果 `GET /jobs/{job_id}/result`

仅 `succeeded` 可拿明细（`{"row_count":N,"rows":[...]}`，按 `latency_ms` 倒序）；
排队/运行中返回 409；**取消或失败的作业一律 409，不出明细**。

### 取消 `POST /jobs/{job_id}/cancel`

- 排队中：从额度队列里撤下；
- 运行中：`interrupt()` DuckDB 连接，查询立即中止；
- 两种情况下结果端点都返回 409。

### 额度视图 `GET /quota`

```json
{"total_bytes":536870912,"available_bytes":117440512,"leased_bytes":419430400,
 "leases":[{"job_id":"b8ccedd91b11","bytes":419430400}]}
```

## 额度与溢写语义

1. 每个作业运行前必须按自己申报的 `max_spill` 拿到额度；拿不到就在 `queued` 状态
   等候（FIFO，先申请先得，大额申请不会被后来的小额申请饿死）。
2. 并行作业持有的额度合计 ≤ `TOTAL_SPILL_LIMIT`，因此它们的 DuckDB 溢写总量
   不会超过共享盘的预算。
3. 作业按申报上限运行仍放不下时，DuckDB 抛出 `OutOfMemoryError`
   （`max_temp_directory_size`），作业标记 `failed`，`error` 含 "spill limit exceeded"。
4. 作业结束（成功/失败/取消）后，**先删除自己的溢写目录，再归还额度**；
   服务启动时也会清理上次崩溃残留的溢写文件。

实现说明：查询故意不在 SQL 里写 `LIMIT`——`ORDER BY + LIMIT` 会被 DuckDB 优化成
流式 top-N 堆，永远不溢写，额度机制就形同虚设。服务执行完整的外部排序
（数据超过 `memory_limit` 即溢写），再从有序游标里取前 N 条交付。

## 本地开发（不用 Docker）

```bash
pip install -r requirements.txt
python scripts/gen_data.py --days 5 --rows-per-day 300000 --out ./data
DATA_DIR=./data SPILL_DIR=/tmp/spill TOTAL_SPILL_LIMIT=512MB \
  DUCKDB_MEMORY_LIMIT=128MB uvicorn app.main:app --port 8000
```

测试：`python -m pytest tests/ -v`（10 个用例：成功排序、日期过滤、超额拒绝、
溢写超限不出明细、并行不超总额、排队/运行中取消、空结果、404）。

## 目录结构

```
app/
  config.py     # 环境变量配置、大小解析
  quota.py      # 溢写额度管理（asyncio 条件变量 + FIFO 等待队列）
  executor.py   # 线程内执行 DuckDB 查询；取消/溢写异常分类；清理溢写目录
  jobs.py       # 作业生命周期：排队等额度→执行→清理→归还额度
  main.py       # FastAPI 路由与生命周期
scripts/
  gen_data.py   # 生成可触发溢写的样例 Parquet 日志
  demo.sh       # 端到端 API 演示
tests/test_api.py
Dockerfile / docker-compose.yml
```

## 已知限制

- 作业元数据与结果保存在内存中，进程重启即丢失（结果不落盘）。
- 并发运行中的作业数只受额度约束，没有单独的 worker 数上限。
- 单条查询内部是 DuckDB 自己的并行；没有做跨节点的磁盘隔离（依赖
  `max_temp_directory_size` 的每作业目录核算）。
