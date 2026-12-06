# 模块导航

| 业务链 | 源码入口 |
| --- | --- |
| 登录、当前身份、Cookie/CSRF | cmd/ticketpulse/main.go → internal/httpapi/session.go → internal/mysqlstore/session.go |
| 创建、幂等、状态变更 | httpapi → internal/ticket → mysqlstore/create.go、actions.go、collaboration.go；状态/历史同事务 |
| 自动化冻结与原子回执 | mysqlstore/automation_config.go、automation_execute.go → causal/cause.go |
| 通知与执行解释 | httpapi/notifications.go → mysqlstore/notifications.go、automation_records.go；当前权限重查 |
| CDC及Kafka | cmd/ticketpulse-sync → syncpipe/capture.go、snapshot.go、queue.go、kafka_identity.go |
| 搜索、当前授权与游标 | search/service.go → mysqlstore/search.go；ES只提供候选 |
| 分析与去重 | syncpipe/analytics_consumer.go → analytics/clickhouse.go；历史事实/当前状态分别归并 |
| 共享资源额度 | syncpipe/auto_consumer.go → flowlimit/redis.go、token.lua；事务前判断及本地在途 |
| 独立恢复 | syncpipe/rebuild*.go、reconcile*.go；持锁连接、源/目标身份、独立Offset及对账 |
| 维护及旧状态拒绝 | projection/gate.go、retired.go；无候选/交接/读选择平台 |
| 安装、过程归属与验证 | scripts/m6_project.py、verify.py、runtime/；明确随机资源与固定发行包 |

API合同见[api](api.md)，当前数据结构见[data-model](data-model.md)，故障边界见[runbook](runbook.md)。旧架构、长篇学习与实验源码保存在私人归档；本导航只解释正式树中的维护职责。
