# TicketPulse

一个用 Go 实现的团队工单系统。用户提交问题，工程师认领并处理，主管协调团队任务；搜索、业务统计、自动化规则和站内通知贯穿协作流程。

项目已完成 M1–M6 和最终体验打磨，正式源码封存于 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)。当前状态为 **FEATURE_COMPLETE — FINAL_POLISH_VERIFIED**，接下来进入源码学习、故障复盘和面试准备。

![工程师工作台：优先展示自己需要处理的任务](docs/reviews/final-polish/screenshots/after/13-engineer-actionable-final.jpg)

## 可以做什么

| 角色 | 主要流程 |
| --- | --- |
| 提单人 | 创建工单，跟进状态和评论，收到解决通知，确认关闭或重新打开 |
| 工程师 | 查看个人待办和团队待认领队列，认领、开始处理、提交解决说明 |
| 主管 | 查看团队业务积压与统计，带原因转派，管理自动化规则与执行记录 |

工单状态为「待处理 → 处理中 → 待确认 → 已关闭」，支持重开和主管干预。详情、评论与历史使用当前 MySQL 权限；写操作通过版本校验拒绝过时修改。

自动化采用事件、条件、动作的规则结构，支持分配负责人、评论和站内通知，每次输入最多执行一个动作。规则编辑提供通知预览，历史执行记录保留当时的冻结配置，循环及连续触发上限有明确解释。

查看 [真实页面图库](docs/reviews/final-polish/screenshots.md) 和 [优化前后对照](docs/reviews/final-polish/comparison.md)。全部图片来自隔离演示环境中的真实 Chrome，使用合成业务数据；公开副本中的运行标识已遮挡。

## 系统如何工作

```mermaid
flowchart LR
    Browser[浏览器 · 三种角色] --> API[Go HTTP API]
    API --> MySQL[(MySQL · 业务与权限)]
    MySQL --> CDC[已提交 Binlog · CDC]
    CDC --> Kafka[(Kafka · 变更事件)]
    Kafka --> Search[ES 消费者]
    Search --> ES[(Elasticsearch)]
    Kafka --> Stats[CK 消费者]
    Stats --> CK[(ClickHouse)]
    Kafka --> Auto[自动化消费者]
    Auto --> Redis[(Redis · 全局与组织额度)]
    Auto --> MySQL
    API --> ES
    API --> CK
```

MySQL 是业务状态的权威来源。Elasticsearch 提供候选，返回搜索结果前再由 MySQL 复核当前权限和版本；ClickHouse 保存事实与状态，通过查询规范去重。自动化写入仍遵守业务事务，通知与执行回执同事务提交，通知不增加工单版本。

Kafka、ES、CK 和 Redis 分别用于事件传播、搜索、统计与自动化额度。这套部署比小团队基础工单所需更复杂，部分机制服务于工程学习；全局成本及简化替代方案见 [完整架构审计](docs/reviews/final-review/technical-audit.md)。

## 值得读的实现

| 工程问题 | 实现与阅读入口 |
| --- | --- |
| 并发修改、权限变化与重复执行 | [业务事务](docs/design.md)、[MySQL 实现](internal/mysqlstore)、[API 合同](docs/api.md) |
| 提交后事件传播及故障重放 | [CDC / Kafka 管道](internal/syncpipe)、[实际复制源身份校验 RCA](docs/cdc-source-identity-rca.md) |
| 搜索候选过期、权限收回与游标身份 | [搜索实现](internal/search)、[候选批次实验](docs/m5-04-delivery.md) |
| 重复事实下的正确业务统计 | [ClickHouse 查询](internal/analytics)、[事实建模](docs/final-data-model.md) |
| 自动化配置变化、原子回执和循环终止 | [自动化执行](internal/mysqlstore/automation_execute.go)、[因果载荷](internal/causal)、[共享限流](internal/flowlimit) |
| 投影损坏后的重建、对账与受控恢复 | [投影恢复](docs/demo-runbook.md)、[恢复边界](docs/m4-03c3-delivery.md) |

实验保留成功、失败和未采纳方案。默认共享限流使用令牌桶，GCRA 是对照；历史 DEFER 优化没有成为正式能力。单机故障实验、局部延迟观察和测试通过均不代表生产规模或高可用承诺。

## 构建与运行

Go 模块要求 **Go 1.24+**，Web 由 Go 内嵌提供，无需 Node 运行产品。完整演示使用 MySQL、Kafka、Elasticsearch、ClickHouse、Redis；Node 与 Chrome 仅用于浏览器验证。当前原生环境脚本面向 macOS arm64。

```bash
git clone https://github.com/2021xs/TicketPulse.git
cd TicketPulse
go mod download
go mod verify
make test
make vet
make build
```

完整隔离演示的准备入口：

```bash
make m6-packages
make m6-environment
make m6-verify
python3 -B scripts/m6_project.py new
# 使用 new 输出的 marker，按运行手册启动本次项目。
```

启动、随机登录凭据、已有库升级与停止步骤见 [运行指南](docs/getting-started.md) 和 [M6 运行手册](docs/m6-runbook.md)。脚本拒绝覆盖已有归属标记或未知资源。完整安装包含 **47 张 MySQL 表**；部分恢复控制表按能力选装，最小 M6 演示安装 31 张。

## 报告与学习材料

| 材料 | 阅读入口 |
| --- | --- |
| 完整 Final Review | [Markdown](docs/reviews/final-review/TicketPulse-Final-Review.md) · [HTML](docs/reviews/final-review/TicketPulse-Final-Review.html) |
| Final Polish 交付与 CDC RCA | [Markdown](docs/reviews/final-polish/Final-Polish-Delivery.md) · [HTML](docs/reviews/final-polish/Final-Polish-Delivery.html) |
| 三角色业务体验、操作步骤与等待 | [体验记录](docs/reviews/final-review/role-experience.md) · [产品评价](docs/reviews/final-review/product-experience.md) |
| 架构、亮点排名与面试风险 | [架构图](docs/reviews/final-review/architecture.svg) · [证据矩阵](docs/reviews/final-review/evidence-matrix.md) · [面试审查](docs/reviews/final-review/interview-verdict.md) |
| 源码学习 | [源码地图](docs/final-source-map.md) · [技术学习手册](docs/ticketpulse-technical-study-manual.md) · [学习路线](docs/reviews/final-review/source-learning-route.md) |
| 版本及证据范围 | [冻结记录](docs/feature-freeze.md) · [382 项源码清单](docs/evidence/source-manifest-v1.0.0-final.json) · [公开证据目录](docs/evidence/index.md) |

Final Review 保留打磨前的发现和373项历史基线；后续修复以 Final Polish 为准。HTML 为静态阅读文件，下载整个仓库后打开即可保留图片和相对链接，GitHub 文件页主要用于查看源文件。原始日志、凭据、运行数据及大规模实验资产留在本地，公开目录会明确说明证据的可访问范围。

## 当前边界

搜索最终一致，单次查询最多扫描2000个候选，不承诺任意低授权分布下都能填满一页。A/B 投影切换限定同机受控进程和维护窗口，没有跨主机 fencing、热切换或自动回滚。CDC UUID 校验保护启动时的源身份一致性，不覆盖检查后任意代理或 DNS 切换。

项目未实现账号生命周期、附件、SLA、外部通知、多动作工作流；完整 Linux/Docker 部署、生产 HA、Redis 故障切换与长期公平未验收。这些限制保留在审计与冻结记录中，功能封存后不再扩展业务、架构或性能治理范围。
