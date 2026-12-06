# TicketPulse 最终源码阅读地图

[CODE/RUNTIME] Final Polish当前状态为FEATURE_COMPLETE — FINAL_POLISH_VERIFIED，入口[最终交付](final-polish-delivery.md)与[CDC RCA](cdc-source-identity-rca.md)。下面Go函数行号按最终工作区重新生成，不以旧HEAD定位。

[CODE] 路径与行号来自M6最终工作区，参考HEAD b881aaf04b5d3964a6054ed6dac2e00055718e60，分支feat/m6-final-automation。相同函数名可能分别出现在Service和领域方法，因此列出所有匹配入口。阅读顺序以真实业务与持久化边界为主；详细原理、异常和三级追问在 [项目全量技术学习手册](ticketpulse-technical-study-manual.md)。

## 创建到自动交接的完整链

用户Cookie或Bearer → HTTP创建校验 → Service参数指纹 → MySQL创建事务（闸门/当前用户/原Auto集合/创建预留/Ticket/History）→ COMMIT → CDC按事务收集Ticket及同版History → Kafka确认 → 保存CDC Checkpoint → ES/CK/Auto三个独立组。

Auto验证源及完整History因果 → 加载准确旧集合 → 条件匹配与最高优先级 → 读取原回执 → 路径/深度检查 → Redis双额度 → 本地在途 → MySQL短事务（当前取消/操作者/版本/目标→一次效果→新History→最终回执）→ COMMIT → Kafka Offset确认 → CDC发布新版本。负责人变化再产生自动交接评论，第三版本落库后触发匹配，无规则命中结束。

[CODE/RUNTIME] 最后一次产品补全增加通知分支：Web规则表单 → 原配置CAS与服务器身份 → 冻结集合/语义 → 原Auto链 → 当前接收人授权 → 通知INSERT + 最终回执 → COMMIT/Offset。此分支没有新History或新工单版本。消息中心每次读取重新授权，点击继续原详情API；执行页从原回执和冻结集合恢复名称及输入路径。

[CODE] 每一个箭头有自己的恢复证据。用户响应只证明本次业务提交；Checkpoint证明发布确认；Auto回执证明效果终态；Kafka Offset证明组消费位置；ES/CK对账证明投影内容。不要把某个日志ID当所有边界的统一完成证明。

## 核心函数索引

括号为本轮源码起始行，函数正文与其调用者应一起读。

| 文件 | 入口（行号） |
| --- | --- |
| [cmd/ticketpulse/main.go](../cmd/ticketpulse/main.go) | run（36） |
| [cmd/ticketpulse-sync/main.go](../cmd/ticketpulse-sync/main.go) | run（31）、supervise（203） |
| [cmd/ticketpulse-auto/main.go](../cmd/ticketpulse-auto/main.go) | run（28） |
| [cmd/ticketpulse-rebuild/main.go](../cmd/ticketpulse-rebuild/main.go) | run（26） |
| [cmd/ticketpulse-control/main.go](../cmd/ticketpulse-control/main.go) | run（31） |
| [internal/config/config.go](../internal/config/config.go) | LoadRouting（12） |
| [internal/httpapi/api.go](../internal/httpapi/api.go) | NewWithOptions（54）、user（142）、create（158）、detail（181）、ticketAction（234）、fail（287） |
| [internal/httpapi/session.go](../internal/httpapi/session.go) | sameOrigin（35）、cookieIdentity（44）、login（72）、logout（104）、me（118） |
| [internal/httpapi/automation.go](../internal/httpapi/automation.go) | automationConfig（16）、saveAutomation（46） |
| [internal/ticket/service.go](../internal/ticket/service.go) | Validate（25）、Validate（54）、Fingerprint（75）、Create（124）、Detail（134） |
| [internal/ticket/actions.go](../internal/ticket/actions.go) | Claim（25）、Start（35）、Claim（47）、Start（65） |
| [internal/ticket/lifecycle.go](../internal/ticket/lifecycle.go) | Resolve（29）、Reopen（39）、Close（49）、Resolve（60）、Reopen（86）、Close（105） |
| [internal/ticket/collaboration.go](../internal/ticket/collaboration.go) | Transfer（92）、ManagementReopen（112）、ManualClose（122）、Transfer（154）、ManagementReopen（206）、ManualClose（227） |
| [internal/mysqlstore/create.go](../internal/mysqlstore/create.go) | Create（16）、replay（87） |
| [internal/mysqlstore/actions.go](../internal/mysqlstore/actions.go) | updateAction（67） |
| [internal/mysqlstore/history.go](../internal/mysqlstore/history.go) | insertActionHistoryCause（22） |
| [internal/mysqlstore/detail.go](../internal/mysqlstore/detail.go) | Detail（14） |
| [internal/mysqlstore/list.go](../internal/mysqlstore/list.go) | List（14） |
| [internal/mysqlstore/session.go](../internal/mysqlstore/session.go) | Login（17）、Session（61）、Logout（81） |
| [internal/mysqlstore/search.go](../internal/mysqlstore/search.go) | BeginSearch（32）、SearchFreshness（125） |
| [internal/mysqlstore/automation_config.go](../internal/mysqlstore/automation_config.go) | InstallAutomation（19）、DetectAutomation（106）、rootCatalog（190）、rootCause（200）、AutomationRuleSet（211）、SaveAutomation（227） |
| [internal/mysqlstore/automation_execute.go](../internal/mysqlstore/automation_execute.go) | AutomationReceipt（24）、ExecuteAutomation（41）、resolveAuto（191）、autoChange（201）、AutomationIsolate（233） |
| [internal/syncpipe/capture.go](../internal/syncpipe/capture.go) | Run（113）、decodeHistory（465） |
| [internal/syncpipe/snapshot.go](../internal/syncpipe/snapshot.go) | Bootstrap（45） |
| [internal/syncpipe/store.go](../internal/syncpipe/store.go) | Lock（41）、SaveCheckpoint（71）、Heartbeat（76）、Delivery（89） |
| [internal/syncpipe/queue.go](../internal/syncpipe/queue.go) | NewQueue（76）、Group（297）、ConsumerClient（303）、Progress（317）、Consume（398）、Replay（542） |
| [internal/syncpipe/kafka_identity.go](../internal/syncpipe/kafka_identity.go) | VerifyQueue（11）、VerifyExistingQueue（16） |
| [internal/syncpipe/consumer.go](../internal/syncpipe/consumer.go) | Run（25） |
| [internal/syncpipe/analytics_consumer.go](../internal/syncpipe/analytics_consumer.go) | Run（73） |
| [internal/syncpipe/auto_consumer.go](../internal/syncpipe/auto_consumer.go) | Init（55）、Run（103）、ruleSet（109）、Process（132） |
| [internal/search/service.go](../internal/search/service.go) | encodeCursor（74）、decodeCursor（86）、Query（106）、candidateBatch（261） |
| [internal/search/elasticsearch.go](../internal/search/elasticsearch.go) | NewElasticsearch（36）、Put（133）、Candidates（254） |
| [internal/analytics/clickhouse.go](../internal/analytics/clickhouse.go) | InsertFact（97）、InsertCurrent（105）、Metrics（178） |
| [internal/syncpipe/rebuild.go](../internal/syncpipe/rebuild.go) | Create（98）、Run（201） |
| [internal/syncpipe/rebuild_snapshot.go](../internal/syncpipe/rebuild_snapshot.go) | freeze（15）、verifySnapshot（231） |
| [internal/syncpipe/rebuild_tail.go](../internal/syncpipe/rebuild_tail.go) | barrier（57）、catchup（83）、Follow（166） |
| [internal/syncpipe/reconcile.go](../internal/syncpipe/reconcile.go) | Reconcile（184） |
| [internal/projection/gate.go](../internal/projection/gate.go) | AcquireBusinessWrite（37）、Freeze（110）、Resume（151） |
| [internal/syncpipe/handoff_control.go](../internal/syncpipe/handoff_control.go) | Pin（150）、Initialize（304）、OpenConsumption（458） |
| [internal/syncpipe/read_switch_control.go](../internal/syncpipe/read_switch_control.go) | InitializeReadSelection（50）、BeginReadSwitch（78）、ValidateReadSwitchDestination（349） |
| [internal/syncpipe/read_switch_commit.go](../internal/syncpipe/read_switch_commit.go) | CommitReadSelection（28） |
| [internal/syncpipe/read_api_drain.go](../internal/syncpipe/read_api_drain.go) | ConfigureReadDrain（59）、ObserveReadDrain（242） |
| [internal/syncpipe/read_api_ready.go](../internal/syncpipe/read_api_ready.go) | ObserveAPIReady（342）、ResumeReadSwitch（396） |
| [internal/readruntime/process.go](../internal/readruntime/process.go) | Inspect（60）、Alive（100）、Listeners（122）、Exited（135）、Scan（147）、CheckScope（207） |
| [internal/automation/model.go](../internal/automation/model.go) | Validate（87）、Select（138）、Allows（193）、InputHash（196）、VerifyReceipt（203） |
| [internal/causal/cause.go](../internal/causal/cause.go) | Identity（33）、Execution（36）、Root（44）、Validate（47）、Next（78） |
| [internal/flowlimit/limit.go](../internal/flowlimit/limit.go) | Validate（26）、Allow（75）、Wait（108） |
| [internal/flowlimit/redis.go](../internal/flowlimit/redis.go) | NewRedis（26）、Keys（41）、Allow（46） |

## 错误与恢复的验证入口

| 问题 | 测试/脚本 | 需要保留的运行证据 |
| --- | --- | --- |
| 创建幂等/并发/权限/版本 | internal/mysqlstore/integration_test.go、actions/lifecycle/collaboration/session集成 | HTTP结果、业务版本、History/请求记录 |
| 原Offset重读/换Offset重放 | automation_integration_test.go、automation_process_integration_test.go | 原/新分区Offset、回执、唯一效果 |
| 实际提交前后进程崩溃 | TestM601ActualSIGKILLAtomicCommitBoundaries | before/after_commit故障时间、父子进程、数据库记录 |
| 用户与Auto同时在途 | automation_concurrency_integration_test.go：TestM601UserAndAutoConcurrentVersionFence | 真实锁等待、两种提交顺序、版本与根 |
| 唯一回执冲突完整回滚 | 同文件：TestM601ReceiptCollisionRollsBackStagedEffect | 暂写标记、胜者终态、最终v1/一历史/一回执 |
| 配置编辑/禁用/缺失/安装冻结 | automation_boundaries_integration_test.go、automation_config.go | 冻结ID、集合修订、墓碑、来源缺失拒绝 |
| 直接/间接环及深度 | causal/cause_test.go、experiment_test.go、automation_causal_integration_test.go | 算法对照与真实CDC路径分别记录 |
| Redis共享/原子/权重/取消 | flowlimit/redis_integration_test.go | 两客户端通过数、网络调用、两Key状态 |
| Redis OOM/实际重启 | resource_integration_test.go、automation_redis_restart_integration_test.go | noeviction失败、Offset保留、burst重置 |
| 固定12根全链成本 | automation_fullchain_integration_test.go、scripts/m6_cost_audit.py | 完整SQL审计、Binlog、Kafka分区、ES/CK/Redis |
| 真实A→B→A与Auto | automation_read_roundtrip_integration_test.go、scripts/m6_suite.py switch | 冻结/进程排空/逐分区标记/两投影差异0 |
| 可交互启动/停止 | scripts/m6_project.py、tests/browser/m6-final.spec.js | 固定二进制哈希、Chrome3项、六回执 |

以上测试文件均在internal/mysqlstore，除明确列出的causal、flowlimit、scripts和browser。真实证据入口与失败经验见 [证据索引](m6-evidence-index.md)。

## 自主复盘方法

最后一次产品补全的入口按职责阅读：

| 源码 | 入口与关键问题 |
| --- | --- |
| [internal/automation/template.go](../internal/automation/template.go) | ValidateTemplate、RenderNotification：四个字面变量、单次替换与展开长度 |
| [internal/mysqlstore/notifications.go](../internal/mysqlstore/notifications.go) | InstallNotifications/DetectNotifications、autoNotify、Notifications、ReadNotifications：017、事务效果与当前权限 |
| [internal/mysqlstore/automation_records.go](../internal/mysqlstore/automation_records.go) | AutomationRecords：组织主管、原冻结名称、回执与因果步骤 |
| [internal/httpapi/notifications.go](../internal/httpapi/notifications.go) | notifications、readNotifications、automationRecords：输入、身份、原Cookie/CSRF与DTO |
| [web/product.js](../web/product.js) | 规则列表/编辑、草稿冲突、消息与执行页；同一会话在途请求及可见轮询 |
| [db/migrations/017_notifications.sql](../db/migrations/017_notifications.sql) | 通知唯一执行身份、本人列表/未读索引与同组织外键 |
| [internal/automation/product_test.go](../internal/automation/product_test.go) | 旧JSON编码、状态变化、白名单文本的纯语义 |
| [internal/mysqlstore/notifications_integration_test.go](../internal/mysqlstore/notifications_integration_test.go) | 原子回滚/回执冲突/权限/冻结/真实Kafka换Offset |
| [internal/mysqlstore/notification_controls_integration_test.go](../internal/mysqlstore/notification_controls_integration_test.go) | 用户并发的两种顺序、Redis和本地在途、完整状态生命周期 |
| [internal/mysqlstore/notification_upgrade_integration_test.go](../internal/mysqlstore/notification_upgrade_integration_test.go) | 旧集合升级和通知真实SIGKILL；复用原崩溃子进程 |
| [tests/browser/m6-product.spec.js](../tests/browser/m6-product.spec.js) | Chrome页面配置、A/B/C闭环、冲突与权限；证据见最终产品交付 |

每个模块先写出输入、权威状态、提交点、重试身份及崩溃后剩余证据，再用已有异常测试逐步对应。不要先背中间件名词。MySQL唯一键、行锁、Kafka日志、external version、MergeTree归并、运行时路径与RedisLua各解决不同职责，理解它们不能互相替代的边界才是第三层追问的重点。

[CODE] 最终功能冻结后，不按本地图新增模块或算法。新的原理问题只进入学习清单；缺陷修复更新行号、运行证据和 [技术决策](final-decisions.md)。

## Final Polish新增入口

| 源码 | 阅读重点 |
| --- | --- |
| internal/syncpipe/capture.go：VerifySource/verifyCaptureEndpoint/Run | 实际TCP身份与可选投影Check解耦，验证先于初始化持久动作 |
| cmd/ticketpulse-sync/migrate.go：migrateKafka | 配置来源、原边界保留、无/旧/新CP路径共同验证 |
| internal/ticket/list.go、mysqlstore/list.go、httpapi/collaboration.go | 有界状态/未分配、COUNT与分页前授权谓词 |
| automation/records.go、mysqlstore/automation_records.go、httpapi/notifications.go | 冻结名称lateral关联、状态/工单号、25项/1000页、主管权限 |
| web/experience.js | 角色默认、合法内部返回地址、白名单字面预览 |
| web/app.js | 角色工作台/同范围请求复用、搜索返回/失效、真实409草稿、初始过期深链接 |
| web/product.js | 对话框、保存中冻结、会话/路由/form实例归属、最新外围与原CAS、历史配置展开 |
| internal/mysqlstore/final_polish*、tests/browser/experience.test.js | 真实双源、迁移/CP/末端、跨页旧名称/权限、预览和内部路径边界 |
