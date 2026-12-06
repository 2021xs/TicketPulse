# TicketPulse 当前架构

TicketPulse 提供团队工单协作和有限事件自动化。业务效果、权限、历史及执行回执以 MySQL 为权威；搜索和统计是异步投影。自动化不包含 LLM、外部 RPC 或长任务。

```mermaid
flowchart LR
    U[提单人 / 工程师 / 主管] --> API[Go HTTP · Cookie/CSRF]
    API --> DB[(MySQL · 状态/历史/权限)]
    DB --> CDC[ROW/FULL Binlog · 已提交事务]
    CDC --> K[(Kafka · 同工单分区)]
    K --> E[ES 独立消费组]
    K --> C[CK 独立消费组]
    K --> A[Auto 独立消费组]
    E --> ES[(Elasticsearch)]
    C --> CK[(ClickHouse)]
    A --> CA[原冻结规则 / 有界因果]
    CA --> R[(Redis · 全局与组织加权额度)]
    R --> SLOT[本地在途事务]
    SLOT --> DB
    API --> ES
    API --> CK
```

搜索取 ES 候选后，用 MySQL 的同一请求快照检查当前组织、团队、人员及业务版本，返回 MySQL 字段。CK 分别追加历史事实和当前状态，查询规范归并重复及迟到版本，不依赖后台 merge。Auto 修改工单会形成新的 CDC 事件；notify 是终端效果，不增加工单版本或历史。

## 进程及职责

| 入口 | 职责 | 常驻 |
| --- | --- | --- |
| cmd/ticketpulse | Web/API、当前身份、业务事务、搜索和统计组合 | 是 |
| ticketpulse-sync -mode=capture | 实际复制源 UUID 预检、事务组装、发布确认、Checkpoint | 是，单源单实例 |
| ticketpulse-sync -mode=consume / ck | 独立组、分区顺序、成功或隔离后提交 Offset | 各一个示例进程；Kafka支持组成员分工 |
| ticketpulse-auto -mode=run | 原规则匹配、回执、因果、共享额度、有界重试 | 是 |
| ticketpulse-control | 写入冻结、精确 freeze_id 恢复、安装与状态 | 否 |
| ticketpulse-rebuild | 独立快照、增量接续、内容对账、失败恢复 | 否 |

正式演示是5个业务进程及MySQL/Kafka/ES/CK/Redis五种组件；没有新增Auto任务Topic或管理微服务。完整安装28表，常用M6安装24表，详见[数据模型](data-model.md)。

## 独立恢复

```mermaid
flowchart LR
    OP[操作者维护窗口] --> G[冻结业务写入 / 停止并核对进程]
    DB[(MySQL 一致快照)] --> J[新命名空间恢复作业]
    K[(Kafka 保留范围)] --> J
    J --> ITEMS[不可变 items / 独立 next_offset]
    ITEMS --> T[ES/CK 目标 · UUID检查]
    T --> REC[源 barrier + 全内容对账]
    REC --> CONF[明确配置标准消费者及API]
    CONF --> RES[验证后显式恢复写入]
```

恢复保留四张作业表，且不修改在线组Offset。作业锁属于一个MySQL连接，冻结输入、目标身份、进度、barrier、报告与状态的控制写入均使用该持锁连接；连接丢失后旧worker不能通过连接池继续写进度。每次下游尝试及进度保存边界复验身份。这增加低频恢复读取成本，未测量瘦身后的性能收益。

候选登记、持久owner/epoch、handoff、读选择、API boot/排空及A→B→A协议已退出正式支持。人工配置步骤及消费组位点限制见[运行手册](runbook.md)，历史实例处理见[升级边界](upgrade.md)。没有跨主机fencing、自动故障切换或热切换保证。

## 源码导航

| 目录 | 当前职责 |
| --- | --- |
| internal/ticket、mysqlstore、httpapi | 状态机、事务、权限、会话及接口 |
| internal/syncpipe | CDC、Kafka、投影、独立恢复与对账 |
| internal/search、analytics | 当前授权检索、规范统计 |
| internal/automation、causal、flowlimit | ECA、因果边界、唯一正式Redis令牌桶 |
| internal/projection | 业务维护闸门与退役状态拒绝，无目标切换平台 |
| scripts/runtime | 版本固定的发行包与明确归属进程；没有旧演示CLI |
