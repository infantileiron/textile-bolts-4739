# 班次底衬候选回读（Shift Readback）

巡演装台组按班次、取货库核对底衬布卷余量。库管按米记录、装台按毫米复核同一批卷；
本模块保证：**所有长度先精确归一为整数毫米，再排序与合计**，因此换单位复核后
候选顺序不变、余量合计一致；迟到的复尺记录照样受理；归批口径由交班现场选定并
写明；补录、换版、回滚并发时，未封账班次按该口径回读，已封账班次永远返回
封账时的原顺序与原数。

## 口径与不变量

- 规范单位为整数毫米 `remaining_mm`。米制输入经 `Decimal(str(value)) * 1000`
  精确换算（`1.005 m` → `1005 mm`，而 `int(1.005 * 1000)` 会得到 `1004`）；
  超过毫米精度（如 `1.0001 m`）返回结构化 400 错误，不静默截断。
- 排序键固定为 `(remaining_mm, roll_id)`：余量少的卷先排；余量相同按卷号
  字典序兜底。米视图与毫米视图在同一整数毫米上排序，顺序逐卷一致。
- 合计为整数毫米求和（不使用浮点累加），同时给出精确三位小数的 `remaining_m`
  字符串与便利数值 `remaining_meters`。
- 每条回读结果同时带 `order`（卷号顺序）、`candidates`/`items`（明细）、
  `total_remaining_mm`、`total_remaining_m` 与所选 `basis`。

## 归批口径（交班现场选定并写明）

班次 `shift_batches` 保存到班时刻 `on_duty_at_ms`、交班时刻 `off_duty_at_ms`
与当前口径 `attribution`；每次选定/改选都向 `shift_handover_decisions` 追加
一条不可变决策（操作人、备注、时刻），并写入审计 journal。

| basis | 含义 | 迟到复尺如何归批 |
|---|---|---|
| `arrival_at` | 按到班时刻/到班批次归批（默认） | 记录挂在提交的班次上，即使复尺时刻晚于交班也计入该班 |
| `remeasure_at` | 按复尺时刻归批 | 仅当 `measured_at` 落在班次 `[on_duty, off_duty)` 时段内才计入该班；班内迟到、跨班复尺归对应时段班次 |

封账后口径与快照一并冻结，不能再改。

## 封账、补录、换版与回滚

- `shift-seal` / `POST /v1/shift/seal`：对整个班次的所有取货库计算一次
  规范顺序与合计，写入 `shift_seals.payload`（含每个库的完整结果），班次置
  `sealed`。此后任何回读都返回该快照（`sealed=true`、`seal_id`），与后续
  补录、发布版本、回滚无关；新服务实例/新进程重开数据库也读到同一快照。
- 向已封账班次补录：事件仍进入只追加的 `shift_events`（`sealed_ignored=1`，
  可审计），但不更新 `shift_head`、不影响快照；响应的 `counts.sealed_frozen`
  列出被冻结的记录。
- `shift-record` / `POST /v1/shift/record`：受理单事件、事件数组或
  `{"shift_id":..., "events":[...]}` 批量；支持 `event_id` 幂等、请求级
  `Idempotency-Key`（同账号同键同内容重放返回原结果）、按 `seq` 的单调
  版本规则；同 `(班次,库,卷,seq)` 不同内容整批回滚（409），旧 `seq` 为
  stale 不移动当前值。
- `shift-publish-version` / `POST /v1/shift/publish-version`（换版）：把当前
  `shift_head` 物化为 `shift_versions` + `shift_version_rows`，记录校验和。
- `shift-rollback` / `POST /v1/shift/rollback`：把开放班次的当前头状态恢复
  到目标版本，并再生成一个 rollback 版本。未封账班次随后按当前口径回读到
  恢复后的顺序与合计；已封账班次不受影响。
- 并发：写事务使用 SQLite `BEGIN IMMEDIATE` + WAL + `busy_timeout`，服务内
  另有可重入锁保护紧凑读模型；读事务获得一致性快照。HTTP 为线程服务器，
  多线程/多请求安全。

## 命令行

```sh
python3 -m app shift-demo                 # 端到端脚本化场景（16 项自检，私有临时库）
python3 -m app shift-handover examples/shift-handover.json
python3 -m app shift-record examples/shift-record-metre.json --key metre-batch-1
python3 -m app --role viewer shift-readback examples/shift-readback.json
python3 -m app shift-verify examples/shift-verify.json   # 米/毫米两视图一致性
python3 -m app shift-seal examples/shift-seal.json --key seal-1
python3 -m app shift-versions
python3 -m app shift-shifts
python3 -m app shift-bench                # 300 万候选 / 12 万次回读规模基准
python3 scripts/shift_scale_check.py      # 同上，带门禁退出码
```

`shift-readback` 输入为 `{"shift_id": "...", "depot": "..."}`，`depot` 可省
略（返回整班各库 bundle）。所有命令沿用根参数 `--db`（默认
`data/catalog.sqlite3`）与 `--actor/--role`。

## HTTP 接口

沿用 `Authorization: Bearer <token>` 与角色矩阵：回读/核对/版本列表需要
`search`（viewer 即可）；交班口径登记与补录需要 `edit`；封账、换版、回滚
需要 `publish`。

| 方法 | 路径 | 作用 |
|---|---|---|
| GET | `/v1/shift/readback?shift_id=&depot=` | 单库完整回读；`depot` 省略返回整班 bundle |
| GET | `/v1/shift/shifts` | 班次与当前口径列表 |
| GET | `/v1/shift/versions` | 换版历史与当前指针 |
| POST | `/v1/shift/handover` | 登记班次/选定或改选归批口径 |
| POST | `/v1/shift/record` | 补录米/毫米事件（支持 `Idempotency-Key`） |
| POST | `/v1/shift/seal` | 封账并冻结整班快照 |
| POST | `/v1/shift/publish-version` | 换版：物化当前状态 |
| POST | `/v1/shift/rollback` | 回滚到 `target_version` |
| POST | `/v1/shift/verify-units` | 米视图 vs 毫米视图顺序/合计核对 |

## 规模与内存

热路径 `ShiftReadbackService.readback_summary` 走 `app.shift_index` 的紧凑
读模型：300 万行打包进预分配 `array` 列与 UTF-8 卷号 arena，分组边界来自
`(shift_id, depot, remaining_mm, roll_id)` 覆盖序扫描；建索引在计时外完成，
12 万次回读只做分组定位与卷号解码。完整 JSON 明细回读（`readback`）走
SQLite 有序查询，用于接口与抽查。

本环境（aarch64、Python 3.11.2）实测 `python3 -m app shift-bench`
（3,000,000 候选 / 120,000 搜索 / 120,000 个班次×库分组，每组 25 卷）：

- 12 万次回读耗时约 **0.62 s**（门禁 1.5 s），约 19.5 万次/秒；
- 进程峰值 RSS 约 **138 MiB**（门禁 160 MiB）；`--unique-rolls`
  （300 万不同卷号）约 132 MiB、0.64 s；
- 200 个抽样分组的顺序与合计与独立 SQLite 排序全部一致。

运行测试：`python3 -m unittest discover -s tests` 或 `pytest -q`
（新增 `tests/test_shift_readback.py`，31 个用例）。
