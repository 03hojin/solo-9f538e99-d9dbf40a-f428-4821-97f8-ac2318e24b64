# 发布单 PostgreSQL 备份 API

发布明细导出断线后补齐备份的服务：一次备份从 **同一个 PostgreSQL 快照**并行导出
`publish_orders`（发布单）与 `publish_order_details`（关联明细）两份 CSV；
单表断线后 **30 秒补读窗口**内可单独重试失败表，已导好的表不重读；
两份 CSV **落盘后立即释放快照**，随后打包 ZIP；**ZIP 完整写完**作业才报 SUCCEEDED
并开放下载。打包失败会清掉坏包、保留 CSV，并在作业查询中给出失败原因；
磁盘恢复可写后，**即使 PostgreSQL 离线**也能用这两份 CSV 重打包取回备份。
全程业务写入照常，快照保证数据一致性。

## 一、架构与关键设计

```
POST /backups
     │
     ▼
┌─────────────────────────────────────────────────────────────┐
│ holder 连接：BEGIN REPEATABLE READ; SELECT pg_export_snapshot()│
│ 事务整单生命周期内保持打开 → 快照 id 不被回收                  │
└──────────────────────────────┬──────────────────────────────┘
                               │ 同一 snapshot_id
            ┌──────────────────┴──────────────────┐
            ▼                                      ▼
 导出连接 A（orders）                     导出连接 B（details）
 BEGIN REPEATABLE READ                   BEGIN REPEATABLE READ
 SET TRANSACTION SNAPSHOT '<id>'         SET TRANSACTION SNAPSHOT '<id>'
 COPY ... TO STDOUT (CSV, HEADER)        COPY ... TO STDOUT (CSV, HEADER)
 → orders.csv.partial → orders.csv       → details.csv.partial → details.csv
            │                                      │
            └──────────────┬───────────────────────┘
                           ▼
              两份 CSV 齐备 → 释放快照（不再依赖数据库）
                           ▼
              PACKAGING：写 backup_<id>.zip.partial → 原子改名 .zip
                           ▼
              SUCCEEDED（ZIP 完整落盘，开放下载）
                  └─ 打包异常 → 删坏包、保留 CSV、FAILED(原因)
                                  └─ POST /jobs/{id}/repackage（只用 CSV）
```

### 需求点如何落地

| 需求 | 实现 |
| --- | --- |
| 两条连接同一快照并行导出 | holder 事务 `pg_export_snapshot()` 取快照；两表各开独立连接 `SET TRANSACTION SNAPSHOT` 复用，协程并行（`app/pg_backend.py`） |
| 业务写入照常 | 快照事务只读、不持有写锁；REPEATABLE READ 快照对新写入不可见，业务表正常增删改 |
| 已导好的发布单不重读 | `TableState.DONE` 的表在重试路径直接幂等返回，每表独立尝试锁，互不影响 |
| 30 秒补读窗口 | 断线时刻 `failed_at` 记 `monotonic` 时间；后台巡检协程 + 重试入口双重校验窗口（`RETRY_WINDOW_SECONDS=30`） |
| 单独重试失败表、沿用原快照 | `POST /jobs/{id}/retry` 只重跑指定表，导出连接仍 `SET TRANSACTION SNAPSHOT` 原 id |
| 快照失效 → 整单失败并释放快照 | holder 被 `pg_terminate_backend` 终止后置 `snapshot_dead`，重试返回 409，作业 FAILED 并 ROLLBACK 释放 |
| 窗口到期未导齐 → 整单失败 | 巡检协程到期自动 FAILED；到期后重试返回 410 |
| 两份 CSV 落盘后释放快照 | `_complete_job` 先 `_safe_release`，再进入 PACKAGING；打包与下载全程不访问数据库 |
| ZIP 写完整才 SUCCEEDED / 开放下载 | 写 `backup_<id>.zip.partial`，`os.replace` 原子改名成功后才置 `package_status=DONE` + `SUCCEEDED`；打包中下载返回 409 |
| 打包失败清坏包、留 CSV、显示原因 | 异常时删除 `.zip.partial` 与 `.zip`，两份 CSV 不动；作业 FAILED，`fail_reason` 与 `package.error` 均由 `GET /jobs/{id}` 返回 |
| 磁盘恢复后离线重打包 | `POST /jobs/{id}/repackage` 只读磁盘上的两份 CSV，不连接 PG；受理即 202，后台写包 |
| 打包中重复请求只返回状态 | 每单打包锁 + `package_status=PACKAGING` 短路，重复请求不启动第二次写包 |
| 其他作业/业务写入不等待本单压缩 | ZIP 写盘走 `asyncio.to_thread`，不阻塞事件循环 |
| 可启动的 Docker Compose | `depends_on: service_started` + entrypoint 限时等待，数据库离线也启动 API（供离线重打包） |

### 作业与打包状态机

```
job.status:      RUNNING ──CSV 齐备──▶ PACKAGING ──ZIP 落盘──▶ SUCCEEDED
                    │                     │
                    └─ 窗口到期/快照失效 ──┴─ 打包异常 ──▶ FAILED（fail_reason）
                                    FAILED(打包) ──repackage──▶ PACKAGING

package.status:  PENDING ──▶ PACKAGING ──▶ DONE
                    ▲             └──────▶ FAILED（package.error）
                    └──────── repackage ────────┘
```

`GET /jobs/{id}` 的 `package` 字段给出 `status / attempts / error`，
顶层 `fail_reason` 对打包失败者包含 `ZIP 打包失败：<原因>`；
`zip_available` 只有在 ZIP 真正存在于磁盘时才是 `true`（文件被删不会谎报成功）。

### 断线模拟的真实度

`simulate-disconnect` 不是打个标记假装失败，而是在 `COPY` 流式读取的批次间隙
**直接关闭导出连接的 socket**（不发终止消息），等价于网络断开；
`.partial` 残文件由管理器清理，补读重新走完整 COPY 但复用原快照。
`kill-snapshot` 则真实执行 `SELECT pg_terminate_backend(<holder pid>)`。
`fail-package` 会真实写出半截坏包再抛磁盘错误，用于演示打包失败清理与重打包。

### 重启与离线重打包

每单目录下维护 `job.json`（作业/表/打包状态、CSV 文件名、失败原因）。
API 重启时扫描备份目录恢复作业：
- 原快照必然已释放，标记 `snapshot_dead`；进行中的作业落为可重打包的 FAILED；
- ZIP 标记 DONE 但文件已丢时自动降级为可重打包；
- 只要 `orders.csv`/`details.csv` 还在，`repackage` 无需数据库即可重建 ZIP。

### 目录结构

```
backup_api/
├── app/
│   ├── config.py          # 环境变量配置
│   ├── models.py          # 作业/表/打包状态机 + 元数据持久化（纯标准库）
│   ├── manager.py         # 核心：快照生命周期、补读窗口、打包与重打包（纯标准库）
│   ├── pg_backend.py      # psycopg3 适配层（快照事务 + COPY 导出）
│   └── main.py            # FastAPI 路由
├── sql/                   # 样例库结构 + 20 万行种子数据
├── tests/
│   ├── fake_backend.py    # 内存假后端（离线自测用）
│   ├── test_core.py       # 核心逻辑 19 项离线自测（无需任何第三方库）
│   ├── test_api_http.py   # FastAPI TestClient HTTP 层自测（无需 PG）
│   ├── test_integration_pg.py  # 真实 PG 集成测试（容器内运行）
│   └── smoke.sh           # /docs 等价的 curl 端到端冒烟（含打包失败/重打包）
├── docker-compose.yml
├── Dockerfile
└── requirements.txt
```

## 二、启动

```bash
cd backup_api
docker compose up --build -d
# 数据库首次启动自动建表并灌入 2000 发布单 + 20 万明细
```

- API 文档（Swagger UI，可直接发起全部操作）：<http://localhost:8000/docs>
- 健康检查：`GET /health`

## 三、/docs 操作流程

### 流程 A：正常备份 + 业务并发写入

1. `POST /backups`，body 留空或 `{}` → 返回 `job_id`
2. 备份进行中调用 `POST /demo/business-write` 多次（模拟业务照常写入）
3. `GET /jobs/{job_id}` 轮询到 `SUCCEEDED`，观察两表 `rows_exported` 不含新写入
4. `GET /jobs/{job_id}/download` 下载 ZIP（内含 orders.csv、details.csv）

### 流程 B：断线 → 30 秒窗口内补读（值班员补齐场景）

1. `POST /backups`，body：`{"fail_tables": ["details"]}`（details 首跑即断线）
2. `GET /jobs/{job_id}` 看到：`orders=DONE`、`details=FAILED`，
   响应里带 `retry_window_left_seconds` 倒计时
3. 此时调下载接口返回 **409**（只有一份 CSV）
4. 30 秒内 `POST /jobs/{job_id}/retry`，body：`{"table": "details"}`
   - 可加 `"fail_again": true` 模拟反复断线（窗口内允许多次）
5. 轮询到 `SUCCEEDED` 后下载 ZIP；orders 的 attempts 始终为 1，没有重读
   （`PACKAGING` 阶段下载同样返回 409，ZIP 写完后才 200）

### 流程 C：导出进行中临时挂断线

1. `POST /backups` 发起后立刻调 `POST /jobs/{job_id}/simulate-disconnect`，
   body：`{"table": "orders"}`
2. 该表下一个 COPY 批次硬断连接，进入补读窗口，后续同流程 B

### 流程 D：快照失效 / 窗口到期

- 快照失效：`POST /jobs/{job_id}/kill-snapshot` → 整单 `FAILED`，
  此后 retry 返回 **409**，快照已释放
- 窗口到期：流程 B 断线后等待 30 秒不补读 → 巡检自动置 `FAILED`，
  此后 retry 返回 **410 Gone**

### 流程 E：打包失败 → 重打包（/docs 可完整操作）

1. `POST /backups` 发起备份，紧接着 `POST /jobs/{job_id}/fail-package`
   body：`{"times": 1}`（下一次打包必失败）
2. `GET /jobs/{job_id}`：`status=FAILED`，`fail_reason` 形如
   `ZIP 打包失败：OSError: ...`，`package.status=FAILED`、`package.error` 同因；
   `zip_available=false`；下载返回 **409**
3. 磁盘上 `backup_<id>.zip` / `.zip.partial` 已被删除，`orders.csv`、`details.csv` 保留
4. `POST /jobs/{job_id}/repackage` → **202 立即返回**（`status=PACKAGING`），
   后台仅用两份 CSV 写包；期间重复调用只返回当前状态
5. 轮询 `SUCCEEDED` 后下载 ZIP 返回 **200**，包内仍是 orders.csv + details.csv
6. 停止 PostgreSQL 后重复第 4~5 步同样成功（不访问数据库）；
   重启 API 后作业元数据从 `job.json` 恢复，仍可重打包

## 四、接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/backups` | 发起备份，可选 `fail_tables` 首跑断线 |
| GET | `/jobs` | 全部作业 |
| GET | `/jobs/{id}` | 作业与各表状态（含补读倒计时） |
| GET | `/tables` | 表清单与作业汇总 |
| POST | `/jobs/{id}/retry` | 窗口内补读指定表 |
| POST | `/jobs/{id}/simulate-disconnect` | 模拟某表读表断线 |
| POST | `/jobs/{id}/kill-snapshot` | 模拟快照 holder 失效 |
| POST | `/jobs/{id}/fail-package` | 模拟打包失败（写坏包后报磁盘错误） |
| POST | `/jobs/{id}/repackage` | 用已落盘 CSV 重打包（不依赖数据库，受理即 202） |
| GET | `/jobs/{id}/download` | 下载 ZIP（ZIP 完整写完才 200，否则 409） |
| POST | `/demo/business-write` | 模拟业务持续写入 |
| GET | `/health` | 健康检查（数据库离线时 503，但 repackage 仍可用） |

## 五、测试

### 离线核心自测（任何装有 Python 3.11 的环境，无需 Docker/PG/第三方库）

```bash
python3 -m unittest tests.test_core -v
```

19 个用例：
- 原有 9 项：同快照并行 + ZIP 门禁、断线补读不重读已完成表、窗口到期失败、
  快照失效拒绝补读、并发写入对快照不可见、ZIP 未齐备拒绝下载、
  重试幂等与参数校验、窗口内反复断线后恢复、导出进行中动态挂断线；
- 新增 10 项：ZIP 写盘期间作业必须 PACKAGING 且下载 409、CSV 落盘即释放快照、
  打包失败清理坏包/保留 CSV/暴露原因、失败后仅用 CSV 重打包（断言零后端调用）、
  打包中并发 repackage 只返回状态且只写一次包、CSV 缺失时拒绝重打包、
  ZIP 内容与最终 CSV 一致、API 重启 + PostgreSQL 离线仍能重打包、
  重启后 ZIP 丢失自动降级并可重建、`job.json` 丢失时按 CSV 恢复后仍可重打包。

### HTTP 层自测（需已安装 requirements，无需 PostgreSQL）

```bash
python3 -m unittest tests.test_api_http -v
```

使用 FastAPI TestClient + 内存假后端，覆盖 `/docs` 上的真实状态码：
PACKAGING 期间下载 409、打包失败原因可见、`POST /jobs/{id}/repackage`
受理即 202、重打包后下载 200、404/409 分支、打包时其它作业导出不被阻塞。

### 真实 PostgreSQL 集成测试

```bash
docker compose --profile test run --rm api-test
```

或服务启动后：

```bash
docker compose exec api sh tests/smoke.sh
```

`test_integration_pg.py` 覆盖同快照语义、业务写入隔离、断线补读、快照失效；
`smoke.sh` 额外覆盖「打包失败 → 409 → repackage → 200」全链路。

## 六、实测与待补说明（如实记录）

**已在当前环境实测通过（Python 3.11 + 真实 PostgreSQL 16 + 真实 uvicorn）：**

- `tests.test_core` 19 项、`tests.test_api_http` 4 项全部通过
- `tests.test_integration_pg` 3 项在真实 PostgreSQL 16.2 上通过
  （`pg_export_snapshot` / `SET TRANSACTION SNAPSHOT` 同快照、业务写入隔离、
  `pg_terminate_backend` 失败语义）
- `tests/smoke.sh` 对真实 uvicorn + PG 全链路通过（含打包失败/重打包）
- 实测修正了两个原本会直接导致真实环境不可用的缺陷：
  1. `tcp_keepalives_*` 不是合法 libpq 参数（正确为 `keepalives_*`），
     原代码每次连接都会报 `invalid connection option`；
  2. psycopg3 的 COPY 数据块是 `memoryview`，原代码调用 `.count()` 会抛
     `AttributeError`，真实导出必然失败。
- 真实离线重打包实测：备份成功后注入打包失败 → 作业 FAILED、坏包清理、CSV 保留；
  `kill -9` 停掉 PostgreSQL（`/health` 503、`POST /backups` 500）后，
  `POST /jobs/{id}/repackage` 仍在 2ms 内返回 202，随后 SUCCEEDED、下载 200，
  ZIP 内容为 orders.csv + details.csv；删除 ZIP 后同样能重建
- 真实并发实测：作业 A 慢速打包（2s）期间，作业 B 完整备份 1.17s 完成、
  业务写入 11ms 完成，均未等待 A 的压缩
- Docker Compose 仅做静态校验（当前环境无 docker，无法实际构建镜像）；
  entrypoint `sh -n`、compose YAML 解析通过

**未完成 / 已知限制：**

- 无 Docker 环境，未实际 `docker compose up --build`、未验证镜像构建与容器网络
- 作业元数据以 `job.json` 每单落盘（非数据库表），进程崩溃瞬间可能少记一次
  状态迁移；重启后进行中作业统一降级为可重打包的 FAILED，不会谎报成功
- 补读窗口固定从**首次断线**起算 30 秒（符合需求字面）；若希望每次断线刷新窗口，
  调整 `TableState.mark_failed` 的计时策略即可
- 目前固定导出两张表；扩展更多表只需在 `models.EXPORT_TABLES` 登记
