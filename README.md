# TicketPulse

TicketPulse 是一个 Go 后端工单系统：提单人提出问题，工程师认领并处理，主管协调团队。搜索、业务统计、有限事件自动化与站内通知贯穿协作流程。

![工程师工作台](docs/images/workbench.jpg)

## 业务协作

工单遵循「待处理 → 处理中 → 待确认 → 已关闭」，支持重开、团队转派与主管干预。创建人验证结果，工程师聚焦个人待办，主管查看团队业务积压并管理规则。

| 页面 | 实际能力 |
| --- | --- |
| [详情与处理](docs/images/ticket-detail.jpg) | 当前负责人、状态、版本、评论和每次操作历史 |
| [运营分析](docs/images/analytics.jpg) | 新增、首次解决、平均首次解决时长与当前业务积压；技术同步信息单列 |
| [自动化配置](docs/images/automation.jpg) | 事件/条件/单动作，通知实时示例预览、版本冲突与执行历史 |
| [站内通知](docs/images/notification.jpg) | 关键节点提醒，读取时重新校验当前权限 |
| [防循环记录](docs/images/cycle.jpg) | 当时冻结规则及停止原因，技术因果详情可展开 |

图片来自当前隔离演示的真实运行页面，使用合成业务数据。原图与公开图关联见[溯源清单](docs/images/provenance.json)。

## 当前架构

```mermaid
flowchart LR
    Browser[三角色 Web] --> API[Go HTTP API]
    API --> MySQL[(MySQL · 业务/权限/历史)]
    MySQL --> CDC[提交后 Binlog CDC]
    CDC --> Kafka[(Kafka · 变更事件)]
    Kafka --> ES[(Elasticsearch · 搜索)]
    Kafka --> CK[(ClickHouse · 分析)]
    Kafka --> Auto[有限事件自动化]
    Auto --> Redis[(全局/组织共享额度)]
    Auto --> MySQL
    API --> ES
    API --> CK
```

[完整架构](docs/architecture.md)说明数据、进程和恢复边界。MySQL是权威；ES只提供候选，返回前重新检查当前MySQL授权/版本。CK按业务键和版本规范归并重复、迟到事实。自动化修改会反馈到CDC，通知为终端效果。

## 核心工程问题

| 主线 | 实现与边界 |
| --- | --- |
| 可靠事件自动化与持久因果治理 | 原不可变规则集合、当前取消与权限、稳定业务身份、效果/回执同事务；重复规则及深度上限终止反馈链 |
| CDC + Kafka + ES/CK同步与恢复 | 实际复制源UUID预检、确认发布后Checkpoint、独立组与有界背压、版本/业务键收敛、Snapshot + Tail与内容对账 |
| 共享流量治理与性能分析 | Redis令牌桶Lua共同判断全局/组织加权额度，本地在途控制，有界失败保留输入；实验保留正负样本，未证明正常HTTP性能保护收益 |

这些机制解决不同问题：事务回执提供业务原子性，Kafka Offset提供运输进度，Redis额度提供尝试速率。不能互相代替，也不将至少一次传播包装为Exactly-once消息系统。

## 数据一致性与故障恢复

业务状态、版本与历史同事务，过时请求明确拒绝。Auto回执与效果原子提交，通知不增加工单版本。下游成功或隔离持久化后提交Kafka Offset，重放保持业务身份。

必要恢复使用新命名空间、不可变快照、独立分区位置、源barrier和全内容校验。维护窗口由操作者冻结、核对进程、配置目标并显式恢复写入；没有候选handoff/持久读选择、自动切换或跨主机fencing。运行期间任意端点切换也不属于一次CDC预检的保证。

## 代表性实验

历史本机后台写入约5提交/秒、搜索200并发、60秒/组：1万工单场景前后约3933/4324 QPS，p99 108.5/99.8ms；10万场景约4073/3595 QPS，p99 109.8/137.7ms。后一组是负向样本，不能推导普遍收益或当前Slim容量。

[实验报告](docs/benchmarks.md)保留规模、基线和限制。原始大型实验与未采纳原型在私人归档，本轮没有重跑压测。缩减代码和表数量不等于性能提升。

## 构建、启动与测试

Go 1.24+、Python 3。Web由Go内嵌，Node仅用于浏览器测试。完整原生演示脚本面向macOS arm64。

```bash
go mod download
go mod verify
make test
make race
make vet
make build
make demo-packages
make demo-environment
make demo-verify
make demo-new
```

`demo-new`输出marker，用它启动本次项目；登录密码在本次私有login.json。现有环境不会重置，未知占用或归属不匹配会拒绝。命令、随机资源及停止步骤见[运行手册](docs/runbook.md)，必要组件门禁见[testing](docs/testing.md)。

## 已知限制

搜索最终一致，候选预算2000，无跨页PIT，不承诺任意低授权分布填满分页。默认演示是单机、Kafka RF1；跨故障域HA、完整Linux/Docker、Redis故障切换与长期公平没有验收。

没有账号生命周期、附件、SLA、外部通知或多Action工作流。人工恢复及历史控制数据清理需要技术操作者，原始大规模实验不随仓库发布。

## 工程文档

[架构](docs/architecture.md) · [设计](docs/design.md) · [API](docs/api.md) · [数据模型](docs/data-model.md) · [运行](docs/runbook.md) · [测试](docs/testing.md) · [取舍](docs/decisions.md) · [CDC RCA](docs/cdc-source-identity-rca.md) · [升级边界](docs/upgrade.md)

当前正式工程状态为 **SLIM_VERIFIED**，支持范围以本仓库的架构、API与运行手册为准。历史完整版本保留于`v1.0.0-final`，历史提交与标签不改写。TicketPulse聚焦后端工程，与独立Agent/Harness项目EvoAgent没有虚构集成关系。
