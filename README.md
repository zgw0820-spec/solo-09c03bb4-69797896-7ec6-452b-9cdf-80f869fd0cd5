# 网关慢请求日志查询服务（两阶段排序版）

值班组一次导出几天的网关慢请求时，只需要几十条最慢记录。旧实现把
**每一行的长路径等全部明细列**一起做全量 `ORDER BY`，数据超过
`DUCKDB_MEMORY_LIMIT` 后大量溢写，很容易撞爆作业的溢写额度。

本服务用 FastAPI 接收「日期范围 + 单次溢写上限」的查询作业，DuckDB 从本地
Parquet 日志取数，并把查询拆成两阶段：

1. **窄键全量排序**：排序只携带 `latency_ms`、`ts` 两个排序键和源行定位
   信息（文件序号 `file_order` + Parquet 物理行号 `file_row_number`），
   长 `path`、`user_agent` 等明细列完全不进排序；
2. **入选后补明细**：取排序后的前 `limit` 个定位符，再从**同一版**
   Parquet 按行号批量取回 12 个明细字段，并按排序顺序拼装返回。

排序/取明细使用同一版 Parquet：作业开始时把涉及的文件 pin 到作业私有
`snap/` 目录（同文件系统用硬链接，跨设备如 Compose 的 `/data` 只读挂载与
`/spill` 卷之间则字节复制），两个阶段都读 pin 住的快照；同时对原路径做
dev/inode/size/mtime 身份校验。同名文件被原子替换且版本不一致时，作业
**failed 并报“文件已换”**，结果接口一律 409、不出明细。

额度规则、API 形状、`MAX_RESULT_ROWS` 行数上限、FIFO 共享溢写池等全部沿用
原设计。

## 快速开始（Docker Compose）

```bash
docker compose up --build
```

- `datagen` 服务先跑一次，生成 5 天 × 300,003 行样例日志（固定
  `--start 2026-12-01`，输出到 `./data/dt=2026-12-0{1..5}/logs.parquet`）：
  - `path` 为约 200–1056 字符的长 URL（平均 ~336 字符），`payload` 仍保留
    ~1 KiB 随机 hex 列；
  - 每天追加 3 条确定性锚点行：5 个文件各一条 `dup-tie-crossfile`
    （`latency_ms=2000000`、同一 `ts=2026-12-03 08:30:00`、**同一个
    request_id**、路径带日期标记），以及每个文件内两条
    `dup-tie-samefile`（`latency_ms=1999999`、同一 `ts`、同 request_id，
    物理顺序 alpha 先于 beta），用于演示并校验并列规则与重复请求号。
- `api` 服务随后在 `http://localhost:8000` 提供 API
  （`./data` 以 **只读** 方式挂载，`/spill` 为命名卷）。

跑端到端演示（正常排序+并列校验、422、排队取消、**8MB 额度下改后能完成**、
Docker 内的前后对比与换文件演练）：

```bash
./scripts/demo.sh http://localhost:8000
```

关键配置（compose 的 `environment`，也是 Dockerfile 的 ENV 默认值）：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `TOTAL_SPILL_LIMIT` | `512MB` | 所有并行作业共享的溢写总额度 |
| `DUCKDB_MEMORY_LIMIT` | `128MB` | 每条 DuckDB 连接的内存上限，超过即溢写到临时盘 |
| `SPILL_DIR` / `DATA_DIR` | `/spill` / `/data` | 共享临时盘 / Parquet 日志目录 |
| `DUCKDB_THREADS` | `2` | 排序连接的线程数（明细补取固定单线程，见下） |
| `MAX_RESULT_ROWS` | `10000` | 单次返回明细的硬上限 |
| `JOB_TTL_SECONDS` | `3600` | 已完成作业保留时长（0=不过期） |

## API（与旧版完全兼容）

### 提交查询 `POST /jobs`

```bash
curl -s -X POST http://localhost:8000/jobs \
  -H 'content-type: application/json' \
  -d '{"date_from": "2026-12-01", "date_to": "2026-12-05",
       "max_spill": "8MB", "limit": 20}'
# 202 {"job_id":"7d657ad5779a","status":"queued","max_spill_bytes":8388608}
```

- `max_spill` 为该作业的溢写上限，接受字节数或 `"256MB"` 这类字符串；
  **超过 `TOTAL_SPILL_LIMIT` 直接 422 拒绝**（永远排不到）。
- `limit` 为返回明细条数（按导出顺序取前 N 条），上限 `MAX_RESULT_ROWS`
  （提交时 `min(limit, MAX_RESULT_ROWS)`）。

### 查进度 `GET /jobs/{job_id}`

```json
{"job_id":"...","status":"running","progress":0.1,"message":"spill quota granted, scanning parquet logs",
 "max_spill_bytes":8388608,"started_at":"...","error":null,"row_count":null}
```

状态机：`queued`（等额度）→ `running` → `succeeded` / `failed` /
`cancelled`。

### 取结果 `GET /jobs/{job_id}/result`

仅 `succeeded` 可拿明细（`{"row_count":N,"rows":[...]}`，字段仍为
`ts, request_id, gateway, method, path, status, latency_ms, upstream_ms,
client_ip, user_agent, bytes_sent, trace_id`，顺序与旧版一致）；排队/运行中
返回 409；**取消或失败（含文件被换）一律 409，不出明细**。

实测前 5 条（锚点行，完整长路径）：

```
 1. lat=2000000ms  2026-12-03T08:30:00  rid=dup-tie-crossfile  path_len=1056
    /LONG-PATH-SAMPLE/crossfile/2026-12-01/0c3bfc49...
 2. ... crossfile/2026-12-02/2b924e4b...
 3. ... crossfile/2026-12-03/181d39d2...
 4. ... crossfile/2026-12-04/52e450cb...
 5. ... crossfile/2026-12-05/a3cce671...
 6. lat=1999999ms  ... rid=dup-tie-samefile  .../samefile/2026-12-01/alpha-row-first/...
 7. .../samefile/2026-12-01/beta-row-second/...
 8. .../samefile/2026-12-02/alpha-row-first/...
```

5 条 `dup-tie-crossfile` 的 request_id 相同，但每条都取回了**本行**的长路径
（日期标记与 md5 段各不相同）；这正是“请求号重复时每条也要取回本行明细”。

### 取消 `POST /jobs/{job_id}/cancel` 与额度视图 `GET /quota`

语义不变：排队中从 FIFO 队列撤下；运行中 `interrupt()` DuckDB 连接；两种情况
结果端点都 409。`GET /quota` 返回
`{"total_bytes":536870912,"available_bytes":...,"leased_bytes":...,"leases":[...]}`。

## 排序与并列规则（实现要点）

阶段一 SQL（窄投影 + 全量排序，无 SQL `LIMIT`）：

```sql
SELECT sorted.latency_ms, sorted.ts,
       m.file_order AS source_file_order,
       sorted.source_row AS source_row
FROM (
  SELECT latency_ms, ts,
         filename AS source_file,
         file_row_number AS source_row          -- DuckDB 物理行号，文件内 0..N-1
  FROM read_parquet(?, filename = true, file_row_number = true)  -- 读 pin 快照
  WHERE ts >= ?::TIMESTAMP AND ts < ?::TIMESTAMP
) AS sorted
JOIN source_map m ON m.snapshot_path = sorted.source_file  -- 5 行的路径→序号映射
ORDER BY sorted.latency_ms DESC,
         sorted.ts DESC,
         m.file_order ASC,        -- file_order = 原文件路径升序的名次
         sorted.source_row ASC;   -- 同一文件内按物理原行序
```

- 主序：`latency_ms` 倒序、`ts` 倒序（日期范围仍是 `[date_from 00:00,
  date_to+1 00:00)` 半开区间作用在 `ts` 列上，与分区目录名无关）。
- `latency_ms` 与 `ts` 都相同：先按**源 Parquet 文件路径升序**
  （`files` 先 `sorted()`，`file_order` 即该次序），同一文件内按
  `file_row_number`（Parquet 物理行序，跨两次读取稳定，已实测）升序。
- 阶段一故意不加 `LIMIT`：阻塞式全外排才会在超内存时溢写，溢写额度机制才有
  意义；只从有序游标 `fetchmany(limit)` 取前 N 个定位符。
- 阶段二按 `(file_order, source_row)` 分组，对每个 pin 快照执行
  `SELECT file_row_number, <12 个明细列> FROM read_parquet(?,
  file_row_number=true) WHERE file_row_number IN (?,?,...)`，
  再按阶段一的定位符顺序拼装。`file_row_number = 常量` 的等值/IN 过滤可被
  DuckDB 下推到 row group（`EXPLAIN ANALYZE` 可见 `Row Groups Scanned: 1/3`、
  `Data Read: 5.9 MB`）。
- 阶段二使用**独立连接且 `threads=1`**：实测 128MB 内存上限下，并行 Parquet
  扫描 + 宽列 IN 过滤会申请 64MiB 大缓冲而 OOM；单线程流式扫描同样配置下
  10,000 行 IN 批量 < 1s 完成。重活（全排序）仍用 `DUCKDB_THREADS=2`。

## 同一版 Parquet 与原子换文件

- 每个作业在拿额度后、开 DuckDB 前调用 `pin_sources()`：对每个匹配文件
  `os.stat` 记录 `(dev, ino, size, mtime_ns)`，并在
  `<spill_dir>/<job_id>/snap/dt=YYYY-MM-DD/logs.parquet` 建立硬链接；
  跨设备（Docker 中 `/data` 绑定挂载与 `/spill` 命名卷通常不同设备）或不允许
  硬链接时回退 `shutil.copyfile` 字节复制。两阶段都只读快照。
- `verify_source_versions()` 在 pin 后、排序前、排序后取明细前各校验一次：
  原路径的 inode/size/mtime 与 pin 时不一致（`os.replace` 同名原子替换必然
  换 inode；原地改写会变 size/mtime），或快照不可读，即抛
  `ParquetFileReplacedError`，`jobs.py` 把作业置 `failed`，`error` 含
  `parquet version mismatch: ... atomically replaced ... 同名 Parquet
  文件已被替换 ...`，结果端点 409。作业目录（含 `snap/` 与两个 phase 临时
  目录）在 `finally` 中先 `rmtree`，再归还额度。
- 自动化演练脚本 `scripts/swap_check.py` 会提交作业、等快照 pin 完，用
  预置的小 Parquet 经 `os.replace` 原子替换 `dt=<swap-day>/logs.parquet`，
  然后断言作业 failed、错误含 `replaced/替换`、结果 409、额度全还。
  Compose 里有一个 `tools` profile 的一次性服务：

  ```bash
  docker compose run --rm swapcheck
  ```

  （该服务以读写方式挂 `./data` 并挂同一个 `spill` 卷，用于同步快照 pin；
  演练会改写被替换的那天数据，之后重跑 `docker compose run --rm datagen`
  或 `python scripts/gen_data.py ...` 即可恢复。）

## 额度与溢写语义（沿用）

1. 每个作业运行前必须按自己申报的 `max_spill` 拿到额度；拿不到就在 `queued`
   状态 FIFO 等候（大额申请不会被后来的小额饿死）。
2. 并行作业持有额度合计 ≤ `TOTAL_SPILL_LIMIT`；每个 DuckDB 连接设置
   `max_temp_directory_size=<job max_spill> B`，溢写超限抛
   `OutOfMemoryException`（含 `max_temp_directory_size`），归类为
   `SpillLimitExceededError`，作业 `failed` 且 `error` 含
   "spill limit exceeded"。
3. 作业结束（成功/失败/取消）后先删除自己的作业目录（溢写 + 快照），再归还
   额度；服务启动时清理上次崩溃残留的 `<spill_dir>/*`。
4. 两阶段各用独立连接、各自的 `tmp-sort/`、`tmp-enrich/` 临时目录，
   顺序执行不重叠；连接关闭即释放排序内存与临时文件。作业对磁盘的峰值占用
   不超过旧单连接方案，另加一份 pin 快照（硬链接不占额外 inode 数据块；
   跨设备复制约等于所选日期范围的 Parquet 体积，本样例 5 天约 267MB）。

## 实测结果（本次环境）

验证机：Linux 7.0 / 8 CPU / 15GiB RAM；Python 3.11.2 + DuckDB 2.0.1
（`requirements.txt` 为 `duckdb>=1.1`，Docker 构建会装同一大版本线）；
样例数据为上面重新生成的 5 天 × 300,003 行、每天 53.3MiB（共 267MiB），
`path` 平均 336 字符、最大 1056。

**同一内存配置（`DUCKDB_MEMORY_LIMIT=128MB`、threads=2）与同一溢写额度下
的新旧对比**（`scripts/bench_compare.py`，旧写法 = 对 12 个明细列做整段
`ORDER BY`；新写法 = 本服务 `run_query` 真实代码）：

| 溢写额度 | 旧宽排序 | 新两阶段 |
| --- | --- | --- |
| `8MB` | ❌ 0.08s 失败：长路径宽排序在 128MB 内存内分配失败（`121.7/122.0 MiB used`）；在旧的短路径数据集上则是撞 `max_temp_directory_size`（`7.7/8.0 MiB`） | ✅ 1.10s 完成，返回 20 行，并列顺序正确 |
| `64MB` | ❌ 失败（宽排序需要约 250MB 级溢写；短路径数据上实测 cap=128MB 时 `127.9/128` 失败、cap=256MB 成功且峰值临时文件 ~250MB） | ✅ 完成，返回 20 行（独立直跑 2.2–4.4s，含跨设备 pin 复制；高负载下 bench 计时有抖动） |

**端到端 API（uvicorn 直跑，与 Compose 相同的环境变量）**：

- `./scripts/demo.sh http://127.0.0.1:8000` 退出码 0：场景 1 作业 2s 成功，
  内置 `check_tie_order` 断言 PASS（5 条跨文件同 request_id 按日期路径有序、
  同文件 alpha<beta、5 条重复请求号各有不同长路径）；600MB 超额 → 422；
  两个 400MB 作业在 512MB 池上观测到 `job1=running / job2=queued` 与额度
  快照 `leased=419430400, available=117440512`；取消排队作业 →
  `cancelled` + 结果 409；job1 成功；**8MB 头条作业 1s 成功、
  `row_count=20, error=None`**；结束后额度 `available=total=536870912`。
- 换文件演练（独立数据副本 + 独立服务，`scripts/swap_check.py`）：
  attempt 1 即 PASS——5 个快照 pin 完后 `os.replace` 替换
  `dt=2026-12-05/logs.parquet`（inode `2545479→2546062`，
  size `55913703→5366`），作业在 `before sort` 版本闸处 failed，
  error 明确含 `atomically replaced ... 同名 Parquet 文件已被替换`，
  `GET /result` → 409，`/quota` 全额归还。
- 测试：`python -m pytest tests/ -v` → **13 passed**（原 10 个用例全部
  保留并加固轮询；新增精确并列/重复请求号用例、真实原子替换的版本闸用例、
  换文件失败的 API 接线用例）。溢写超限用例改用 16MB 内存的专用应用，
  仍稳定断言 `spill limit exceeded` + 409 + 额度归还；实测
  `--memory-limit 16MB --cap 8MB` 时新窄排序也会撞 `max_temp_directory_size`
  并被归类为 `SpillLimitExceededError`，说明额度规则没有被削弱。
- `docker compose -f docker-compose.yml config`（Compose v2.32.4）校验通过，
  `swapcheck` 服务在 `--profile tools` 下渲染正确。

## 本地开发（不用 Docker）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt pytest httpx
python scripts/gen_data.py --days 5 --rows-per-day 300000 \
    --start 2026-12-01 --out ./data
DATA_DIR=./data SPILL_DIR=/tmp/spill TOTAL_SPILL_LIMIT=512MB \
  DUCKDB_MEMORY_LIMIT=128MB uvicorn app.main:app --port 8000
```

测试：`python -m pytest tests/ -v`（13 个用例）。
前后对比与换文件演练：

```bash
PYTHONPATH=. python scripts/bench_compare.py --data-dir ./data --cap 8MB
PYTHONPATH=. python scripts/swap_check.py --base-url http://127.0.0.1:8000 \
    --data-dir ./data --spill-dir /tmp/spill
```

## 目录结构

```
app/
  config.py     # 环境变量配置、大小解析（未改）
  quota.py      # 溢写额度管理（asyncio 条件变量 + FIFO 等待队列，未改）
  executor.py   # 两阶段查询、pin 快照、版本校验、取消/溢写分类、清理
  jobs.py       # 作业生命周期；新增 ParquetFileReplacedError → failed 处理
  main.py       # FastAPI 路由（API 未变；失败作业结果端点仍 409）
  models.py     # Pydantic 模型（未改）
scripts/
  gen_data.py    # 长路径 + 重复 request_id 池 + 确定性并列锚点
  demo.sh        # 端到端演示（含并列断言与 8MB 头条场景）
  bench_compare.py  # 旧宽排序 vs 新两阶段的同配置实测对比
  swap_check.py    # 原子换文件 → failed/409/额度归还的自动演练
tests/test_api.py  # 13 个用例
Dockerfile / docker-compose.yml  # 新增 swapcheck tools 服务、datagen 固定日期
```

## 已知限制与本次未完成事项

- **本沙箱没有 Docker 守护进程、没有 docker CLI、且禁止用户命名空间/无 root**，
  因此未能在此环境真正执行 `docker compose up --build` 起容器；已用同一
  Python 3.11 + 同大版本 DuckDB 的虚拟环境直接跑通 uvicorn、demo、
  swap_check 与全部测试，并用 Compose v2 校验了 compose 文件。容器内的最终
  验收（`docker compose up --build` + `./scripts/demo.sh` +
  `docker compose run --rm swapcheck`）需在有 Docker 的环境执行一次。
- 作业元数据与结果仍只保存在内存中，进程重启即丢失（沿用原限制）。
- pin 快照在跨设备时是整文件字节复制（5 天范围约 267MB/作业，作业结束即删）；
  高并发且日期范围大时会有短暂额外 IO/磁盘占用，但不占 DuckDB 溢写额度、
  且与作业目录一起清理。
- 明细补取固定单线程以规避紧内存下并行扫描的大缓冲 OOM；排序仍并行。
- 版本闸是“检测到换版即失败”的保守策略：即便 pin 快照仍能读旧版，只要原路径
  身份变化就拒绝出结果（符合“文件已换应报错、不出明细”的要求）；换版发生在
  排序之后、补取期间的极小窗口内，补取读的是 pin 快照，不会混版。
- 没有新增任何 API 端点；换文件演练通过独立脚本与可选 Compose 服务完成。
