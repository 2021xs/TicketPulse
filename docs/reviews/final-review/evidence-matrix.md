# 技术亮点与证据矩阵

> **历史审计的公开副本（2026-12-06，Final Polish 之前）。** 下文的373项清单、未提交状态、UX01–UX08及SRC01结论保留审计当时事实；当前382项正式版本已封存为 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)。后续修复及真实验收见 [Final Polish](../final-polish/Final-Polish-Delivery.md)。公开副本只脱敏和修复链接，未删除负面实验、UNKNOWN或架构限制。历史源码行号保留在文字中；源码链接定位封存文件，行号可能因后续修复变化。原始日志、运行数据、源码压缩包及大规模实验资产均 [留在本地](../../evidence/index.md#final-review)，不作为公开下载承诺。

事实与评分分开；下面是证据入口。原文件路径、复制文件与SHA-256在[evidence/registry.json](../../evidence/index.md#final-review)，每项详细调用链/原理/五层追问在technical-audit.md。

| 技术点 | 源码入口 | 实验/故障/本轮事实 | 证据层级与限制 |
| --- | --- | --- | --- |
| Go并发与工程 | [internal/syncpipe/queue.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/queue.go) | 本轮race-current.log；历史取消/在途案例 | CODE+RUNTIME；race不证明跨进程事务正确性 |
| MySQL事务/幂等 | [internal/mysqlstore/actions.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/actions.go) | runtime-mysql；UserAndAuto/ReceiptCollision案例 | CODE+RUNTIME；动作非创建式原结果回放 |
| Binlog/Checkpoint | [internal/syncpipe/capture.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/capture.go) | matrix-summary；SIGKILL/CDCOffset案例 | CODE+历史RUNTIME；单捕获/日志保留，无自动主库接续；默认实际TCP源UUID预检缺口 |
| Kafka消费/背压 | [internal/syncpipe/queue.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/queue.go) | matrix-summary；实际进程/新Offset重放 | CODE+历史RUNTIME；默认RF1；三Broker同机 |
| ES权限/分页 | [internal/search/service.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/search/service.go) | permission-summary；ab-result-check；截图43 | CODE+RUNTIME；1%page20不完整；无PIT |
| CK事实/聚合 | [internal/analytics/clickhouse.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/analytics/clickhouse.go) | final-plans；c20成功/c50预热失败；runtime-ck | CODE+RUNTIME；当前SQL与历史最终metrics.sql逐字一致 |
| Snapshot/Tail/barrier | [internal/syncpipe/rebuild_snapshot.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/rebuild_snapshot.go) | recovery/final-status；proof-vector | CODE+历史RUNTIME；百万未运行；复制完整输入成本 |
| A/B读切换 | [internal/syncpipe/read_switch_commit.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/read_switch_commit.go) | fault-matrix；proof-vector | CODE+历史RUNTIME；同机维护窗口，无请求级fencing |
| Auto冻结/回执/notify | [internal/mysqlstore/automation_execute.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/automation_execute.go) | SIGKILL/旧集合/通知原证据；本轮7回执2通知 | CODE+RUNTIME；同库单效果；外部RPC未知 |
| 因果/防循环/延展 | [internal/causal/cause.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/causal/cause.go) | depth/loop-restart；截图51；runtime-mysql | CODE+RUNTIME；单父同Ticket；单根1+D |
| Redis token/GCRA | [internal/flowlimit/redis.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/flowlimit/redis.go) | distributed-rate；实际Redis重启；三臂成本 | CODE+历史RUNTIME；共享额度证明，HTTP保护未知 |
| 性能实验/定位 | [internal/syncpipe/reconcile.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/reconcile.go) | repeated-ab；M504正负样本；DEFER决策 | CODE+历史RUNTIME；不同环境/端点不能混为最终容量 |
| 部署/诊断/恢复 | [scripts/m6_project.py](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/scripts/m6_project.py) | runtime-ownership/stop；metadata-loss | CODE+RUNTIME；原生macOS路径验收，完整Docker/Linux未知 |
