# TicketPulse 工程约定

产品依据为 PRD v0.2（2026-11-03）及 M1-03 用户冻结的异常恢复规则。M1-01 创建/详情，M1-02A 认领/处理，M1-02B 解决/重开/关闭；M1-03 转派、主管恢复/人工关闭、评论和 MySQL 三列表；M1-04 密码登录、有限期 Cookie 会话、候选数据和 Web MVP。新迭代先读 README.md、docs/api.md、docs/design.md 及目标轮交付文档。

HTTP 协议在 internal/httpapi，规则与用例在 internal/ticket，MySQL 在 internal/mysqlstore，Web 在 web/ 并由 Go 内嵌同源提供。Cookie 写请求校验 Origin 和 X-CSRF-Token；密码用 bcrypt，随机会话仅存 SHA-256，禁止记录原凭据。业务状态、版本和对应历史必须放在同一个事务。当前用户与角色从服务器凭据和数据库取得，不接受客户端身份字段。

db/schema.sql 是新库基线。已有库后续结构变更使用显式迁移，不重新初始化已有数据。测试只连接本项目隔离 MySQL，创建自己的随机测试库；不连接现有业务实例。脚本拒绝覆盖非本项目数据。

常用命令：make test、make integration、make vet、make build、make smoke、make smoke-actions、make smoke-lifecycle、make smoke-collaboration、make smoke-session、make browser。动作及评论均使用 ticket_id、expected_version；旧版本重试返回冲突，不返回原结果。工单锁、当前人员/团队校验、版本更新、评论和历史属于同一事务。重开保留有效负责人；负责人失效且团队有效则清空负责人、回待处理并记录 reopened_requeued；团队失效返回 TEAM_UNAVAILABLE，由主管带原因 management-reopen 到有效团队。first_resolved_at 只写首次，reopen_count 每次重开加一，说明保留各次快照。评论增加工单版本与更新时间并写关联历史，列表及详情用请求内只读快照，不用旧团队授权。Go 测试采用标准 testing，运行 Go 依赖为 MySQL 驱动与 bcrypt，Playwright 仅验证浏览器。路径相对项目根目录，运行路径由脚本自身推导。

修改前核对当前源码与相关验收记录。公开文档只记录本项目行为和公开依赖，不包含组织内部标识、路径、链接或凭据。未经用户明确要求，不提交、不推送、不创建远端仓库。

M2-01：internal/syncpipe 捕获已提交 ROW/FULL Binlog，JetStream 发布持久确认后保存 MySQL 检查点，ES 严格 external version，成功/隔离持久化后才 AckSync。评论触发工单版本投影，正文不全文索引。internal/search 与 mysqlstore/search.go 批量执行当前 MySQL 授权，不返回原始 ES 计数或字段；游标加密绑定用户/查询，预算耗尽失败。006_search_sync.sql 是同步控制表唯一 DDL；运行 Go 依赖增加公开 go-mysql 与 NATS 客户端。make search-setup/sync/run-search/search-status/integration-search/smoke-search/browser-search；原生服务数据在忽略目录，测试只清理自己随机命名的数据库/流/索引。

M2-02 默认 Kafka：acks=all、幂等生产者、有限重试；008_kafka_sync.sql 保存独立捕获检查点、Topic ID、分区/Offset 失败记录及水位。旧 CDC 检查点使用 make kafka-migrate 接续，禁止直接从日志头切换。关闭自动 Offset 提交，按分区顺序在下游成功或持久隔离后提交，暂时失败仅暂停失败分区；组内可多实例，捕获保持单实例锁。NATS 已退出 Go 运行依赖，旧控制数据与 M2-01 证据保留。M3：消息含当前工单与不可变 History，CK 独立组用两张 MergeTree 表保存事实与状态；SQL 按动作版本去重/取首次、按最大版本取最新，正确性不依赖 merge。十工单 Gold 在 tests/analytics/prd_gold.json，禁止正式 SQL/计算函数生成预期。事件团队来自历史快照，当前团队仅用于积压；看板日期 Asia/Shanghai 左闭右开，普通用户不可访问统计。每分区 Kafka Offset 才是进度，不能将总和当连续水位。新空间 schema+006+007+008；已有数据只增迁移。make integration-analytics/smoke-analytics/browser-analytics。

M6 是最后一个功能里程碑。先读 docs/m6-contract.md、docs/m6-final-delivery.md、docs/m6-runbook.md 和 docs/feature-freeze.md。DIRECT_KAFKA 沿用业务 Topic、Auto 独立组；工单修改动作 assign/comment，notify遵守文末补充合同，每输入至多一个效果，最高优先级并列终态拒绝。原业务事务冻结完整不可变规则集合，旧子事件继承原版本；当前权限、目标和工单版本重新校验，停用/删除取消旧代次。效果、版本、History、最终回执同事务，唯一键冲突必须完整回滚；幂等身份不依赖 Offset 或 Redis。

016 由 ticketpulse-auto 安装，要求011；新增四张 Auto 表和 History 来源/完整有界因果载荷，安装保留业务冻结，替换全部旧写入进程后显式恢复。用户操作新根，Auto继承路径；重复 RuleID+TicketID 与最大深度分别拒绝。缺失/非法原因果隔离，不能重置空根。Redis 默认共享令牌桶，GCRA/local 为受控对照，Lua同次判断全局/组织两额度；不得在 MySQL 事务内等待。暂时失败不提交 Offset，累计重试预算耗尽停止供人工恢复，不无限重启或 fail-open。

最终项目进入功能冻结：不增加中间件、业务模块或架构方向，不重开 DEFER 性能原型；仅修正确性、必要部署与文档错误。历史资产保留；实验只能使用明确归属的新随机资源。make integration-auto、make m6-switch、make m6-experiment、make m6-static；固定实验规模和停止条件，不自动追加压测。

用户于 2026-12-05 明确批准 M6 最后一次产品体验补全，补充合同见 docs/m6-product-contract.md。正式动作增加 notify；状态触发器来自已有 Before/After 和领域动作，新集合 semantics=2，旧 semantics=1 不改写不重新解释。017 增加单一通知表；通知 INSERT 和最终回执同事务，不增加工单版本、不写 History、不产生工单 CDC。API/Web 沿用当前组织主管、Cookie/CSRF 和当前工单权限，通知正文在读取时重新授权。验收完成后仍为 FEATURE_COMPLETE，停止功能扩张，进入学习和面试准备。

2026-12-06用户授权Final Polish缺陷修复已验收，状态FEATURE_COMPLETE — FINAL_POLISH_VERIFIED，入口docs/final-polish-delivery.md。角色默认不得覆盖合法深链接，MySQL列表状态/未分配与历史记录筛选均在分页前，历史名称取原冻结集合。新默认演示负责人变化通知不增版本，已有配置不迁移。Capture及Kafka迁移须在Bootstrap/Checkpoint/快照前核对实际TCP源UUID，不把启动预检解释为运行期间fencing。之后停止开发扩张，只进入学习与复盘；不擅自提交/推送。
