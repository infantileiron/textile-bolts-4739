# 绷幕器材间·巡演底衬布卷借用索引

九人巡演后勤组为剧场补领底衬布卷。供方陆续回传布卷尺寸、换库和撤销事件，师傅需要按实物宽度、下个装台时段及车库分配本次借用。

## 本地运行

运行环境为 Python 3.11.2。只使用标准库，SQLite 以 WAL 模式保存状态。

```sh
python3 -m app seed
python3 -m app demo
python3 -m app deltas --limit 4
python3 -m app --actor demo-viewer --role viewer search examples/query.json
python3 -m app --actor demo-viewer --role viewer search examples/dirty-query.json
python3 -m app operate examples/operation.json --key sample-operation
python3 -m unittest
```

## 班次底衬候选回读

装台组按班次与取货库核对底衬卷：米/毫米输入统一精确归一为整数毫米后排序与合计，
短余量卷先排、同余量按卷号兜底，换单位复核顺序与合计不变；迟到复尺照收，归批口径
（按到班时刻 `arrival_at` 或按复尺时刻 `remeasure_at`）由交班现场选定并写明；
封账班次冻结原顺序原数，补录/换版/回滚只影响未封账班次。

```sh
python3 -m app shift-demo                                   # 16 项端到端自检
python3 -m app shift-handover examples/shift-handover.json  # 交班选定归批口径
python3 -m app shift-record examples/shift-record-metre.json --key metre-1
python3 -m app --role viewer shift-readback examples/shift-readback.json
python3 -m app shift-verify examples/shift-verify.json      # 米/毫米一致性核对
python3 -m app shift-bench                                  # 300 万候选 / 12 万次回读
```

规模门禁（本机实测）：12 万次回读约 0.62 s（≤1.5 s），峰值 RSS 约 138 MiB（≤160 MiB）。
完整规则、HTTP 字段与压测说明见 [docs/shift-readback.md](docs/shift-readback.md)。

正常样例首条结果为 `BT-104`。异常样例命令报告结构化输入错误。

## 业务流程

- 07:50 接收 backing_feed_06.json 的布卷上线和属性变动。
- 08:05 以黑色斜纹、宽 145 厘米、可用长 15 米查找 10:00–11:00 底衬。
- 08:10 后台登记一笔早到晚达的旧事件，仅留其拒收理由。
- 08:15 将 BT-104 撤离，并验证较旧的上架记录无法复活。
- 08:20 若新投影切换涉及坏数据，将读取指针拨回前一索引水位。
- 08:30 再核已撤与已借布卷仍不可借，将本班候选交给装台组。

## HTTP 服务

设置三个不同的 CATALOG_*_TOKEN 后运行 `python3 -m app serve --seed`。使用 Docker 时，也可运行 `docker compose up --build`。默认绑定同机的 8000 端口。

可用接口见 [HTTP 字段](docs/http.md)，上线与回滚规则见 [变更发布](docs/releases.md)。
