# TicketPulse M6 最终证据索引

2026-12-05批准、2026-12-06再次冻结的最后一次产品补全证据在 [最终产品交付](m6-product-delivery.md)：8项通知集成、18项原M6门禁、10项定向回归、4项Chrome闭环、最终静态与逐版本投影证明。原技术证据及失败记录在下文原位置保留，没有重新进行大规模性能实验。

[RUNTIME] 本文件给出最终门禁的实际文件位置及口径，路径以仓库根为准。全部证据来自本项目归属明确的隔离实例/随机逻辑资源。artifacts与.local不进入源码版本库；下面链接在保留证据的本机可读，干净checkout须按 [运行手册](m6-runbook.md) 复现。源码与原始测量使用CODE/RUNTIME，解释使用INFER，未验证使用UNKNOWN。

## 最终门禁

| 范围 | 结果 | 实际入口 |
| --- | --- | --- |
| 规则/因果纯算法 | 5顶层测试PASS；有界四模式16结果 | [governance.log](../artifacts/m6-final/runs/20261203T120655.583547Z-m6/governance.log)、[算法JSON](../artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/algorithm-governance.json) |
| M6可靠执行/配置/因果/故障 | 16PASS，SIGKILL子入口直接SKIP由父真实启动 | [M6日志](../artifacts/m6-final/runs/20261203T120655.583547Z-m6/m6.log)、[摘要](../artifacts/m6-final/runs/20261203T120655.583547Z-m6/summary.json) |
| 安装来源丢失后拒绝重装 | 1PASS补验 | [元数据补验](../artifacts/m6-final/runs/metadata-final-20261203T120922Z/summary.json) |
| 用户与Auto同时在途，最终回执冲突回滚 | 2PASS；两提交顺序、实际暂写后回滚 | [并发日志](../artifacts/m6-final/runs/concurrency-final-20261203T124506Z/concurrency.log)、[证据](../artifacts/m6-final/runs/concurrency-final-20261203T124506Z/evidence) |
| Redis算法/多维/权重/取消/配置/OOM | 7顶层测试PASS | [flow.log](../artifacts/m6-final/runs/20261203T120655.583547Z-m6/flow.log)、[共享速率](../artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/distributed-rate.json) |
| 原业务/投影MySQL回归 | 70PASS；8ES环境失败之后定向8PASS | [原完整日志](../artifacts/m6-final/runs/20261203T113111.350671Z-regression/mysql-regression.log)、[8项补跑](../artifacts/m6-final/runs/targeted-es-20261203T113646Z/failed-es.log) |
| 原同步集成 | 11PASS | [同步日志](../artifacts/m6-final/runs/targeted-es-20261203T113646Z/sync-final.log) |
| 原A→B→A及启用Auto往返 | 2PASS，原与候选差异0 | [往返日志](../artifacts/m6-final/runs/20261203T111916.848729Z-switch/roundtrip.log)、[摘要](../artifacts/m6-final/runs/20261203T111916.848729Z-switch/summary.json) |
| 当前运行源码race/vet/module/Python | PASS | [静态摘要](../artifacts/m6-final/runs/20261203T122754.016691Z-static/summary.json) |
| 额外全部集成标签编译/JS语法 | PASS | [标签/JS检查](../artifacts/m6-final/final-checks/20261203T123922.275505Z/summary.json) |
| 最终新增补验和会话测试字段修正的全标签vet/构建/Python | PASS | [最终检查](../artifacts/m6-final/final-checks/20261203T124748.809287Z/summary.json) |
| Chrome真实业务 | 3PASS；自动两效果、生命周期v8、Search/Gold/权限 | [浏览器结果](../artifacts/m6-final/project/20261203T114935.355412Z/browser/2026-12-03T11-56-31-521Z) |
| 交互项目 | 五个业务进程启动/退出，6成功回执/0隔离 | [项目证据](../artifacts/m6-final/project/20261203T114935.355412Z) |
| 所属组件恢复/缺失数据拒绝 | PASS；MySQLUUID/KafkaClusterID/6回执不变 | [恢复证明](../artifacts/m6-final/environment-resume/20261203T124100.514472Z/resume-proof.json) |
| 最终定向停止 | 所有M6组件与API端口关闭，数据/证据保留 | [关闭证明](../artifacts/m6-final/final-closeout/20261203T125221.680537Z/final-state.json) |

顶层测试计数不包括所有子案例，不应把这些不同范围简单相加成一个全项目覆盖率。原回归是“完整70通过+8环境失败后定向全部通过”，不是改写成首次78全部通过。

## 故障时间线与数据库/位点

M6主证据目录为 [ticketpulse_m6_evidence_dir](../artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir)。每份包含本次随机schema、时间、原History/回执及对应位点，以下是直接可检索的文件名。

| 问题 | 文件后缀 | 证明 |
| --- | --- | --- |
| 提交响应丢失/8客户端重放 | AtomicRollbackUnknownCommitAndConcurrentReplay-atomic.json、fresh-race.json | 效果与回执同事务、唯一版本 |
| 真实COMMIT前后SIGKILL | ActualSIGKILLAtomicCommitBoundaries-SIGKILL.json | 父子进程/故障点/提交前后记录/恢复结果 |
| 效果提交后Offset前中断 | KafkaCDCOffsetAndPostCommitRecovery-cdc-kafka.json | 同输入重读、后续因果CDC |
| 实际API/CDC/Auto重启 | ActualAPI_CDCAutoProcessRestartAndReplay-actual-process-restart.json | 三二进制PID/日志、根父路径、原与新Offset |
| 规则普通编辑/禁用/用户后写 | ConfigFreezeDisablePermissionAndStaleInput-freeze.json | 旧集合/取消代次/stale |
| 权限/CSRF/租户 | AutomationConfigCookieCSRFAndTenant-config-http.json | 同源写、客户端身份拒绝、其他组织不变 |
| 真实环与独立新根 | RealIndirectLoopReplayAndRestart-loop-restart.json | v4停止、新根到v7、重放版本不增 |
| 深度/非法因果/快照 | RealDepthMissingIdentitySnapshotAndSourceIsolation-depth-isolation.json | 终止/隔离，不重置原因果 |
| Redis不可用及实际重启 | RedisFailureKeepsOffsetAndProtectsMySQL-redis-outage.json、ActualRedisRestartRetainsInputAndResetsBurst-redis-real-restart.json | 未提交Offset、无业务效果、恢复一次、burst重置 |
| 累计预算耗尽 | RetryBudgetRetainsUnfinishedInput-retry-budget.json | 有界停止、输入保留、操作者恢复 |
| CLI隔离重放 | CLIIsolationReplayRetainsOriginalBytes-isolation-cli.json | 正文不改、摘要一致、新Offset与审计 |
| 安装/来源丢失/新legacy | InstallationRetainsFreezeAndNoSilentRepair-installation.json、InstalledMetadataLossAndPipelineFailClosed-metadata-loss.json、NewLegacyAndIsolationPayloadImmutability-new-legacy.json | 不静默修复、不把旧源误作新根 |

这些后缀前面带TestM601/TestM602/TestM603完整测试名。最终并发补验的数据单独保存在其evidence目录，包含performance_schema锁等待证明和最终数据库状态。

## 有界全链成本与解释

[RUNTIME] 最终有效实验为 [20261203T121422.509104Z-experiment](../artifacts/m6-final/runs/20261203T121422.509104Z-experiment/summary.json)，每臂12用户根、50ms计划间隔、相同规则，各一次有效样本。disabled表示没有Auto消费者，但M6迁移/配置仍安装，不是旧源码零AutoDDL基线。race和general log开在三组，样本不能作为生产毫秒承诺。

| 文件 | 应读取内容 |
| --- | --- |
| *-bounded-fullchain.json | HTTP/Auto/Search首见、实际效果、Binlog原始事件、Kafka逐组位点、ES/CK、Redis、池等待、最终对账 |
| *-complete-sql-audit.json | 完整源连接的Query/Execute次数；SQL表采用这份结果 |
| *-sql-executions.json | 去值后的语句形态/时间/连接，学习多读/控制写来自哪里 |
| fullchain.log、source.json | 测试结果与当时源码哈希，不用HEAD替代未提交工作区 |

三组完整SQL为469/1422/1584，Binlog字节98,178/332,340/333,334，原始事件612/1927/1937；业务Kafka12/36/36，ES与CK事实/状态12/36/36，实际额外效果0/24/24。共享限流组75申请/51暂拒，Auto P95约2.471s；无限流约140.879ms。池等待全部0，HTTP资源保护收益未被本样本证明。完整口径和其他指标见 [交付报告](m6-final-delivery.md)。

[RUNTIME/INFER] 追加只读SQL审计没有再次产生业务负载。初始digest遗漏prepared Execute、初始线程快照漏闲置连接，旧不完整结果保留并明确标注；最终按新schema全部Connect范围复核。源码观察器也已修正结束时线程清单，语义不影响Auto效果。

## 失败经验与保留资产

- [RUNTIME] ES默认/13GiB低水位导致索引分配失败，本轮所属实例调整10/9/8GiB后8项通过；原失败日志保留。旧环境未被修改。
- [RUNTIME] 旧动态统计测试窗口结束导致日期不符，改为当天右界；固定人工Gold未变。
- [RUNTIME] 全链观察先完成效果、再看Lag0时漏掉尚未发布的末尾CDC，补为最终CK事实+分区向量两项门禁。错误CK表名/证据目录问题也保留日志。
- [CODE/RUNTIME] Lua错误不自动回滚、同namespace混算法会倍增配额的设计缺口已修为先校验/单MSET/共享签名，OOM/配置故障分别验证。
- [RUNTIME] 浏览器错误来自测试会话已登录与误从closed重开，修测试而不扩业务接口。
- [CODE] 全标签vet发现原会话测试三个未标字段字面量，补字段名后通过，输入内容与行为未变。

artifacts/m6-final/runs中之前失败和重复修复后的运行全部保留；它们不都是最终有效实验。历史M4/M5及DEFER性能资产在原位置，M6没有重新开发或宣称它们的收益已进入默认执行路径。

## 源码身份和未确认事项

最终分支feat/m6-final-automation，HEAD b881aaf04b5d3964a6054ed6dac2e00055718e60，工作区未提交。最终源码清单记录全部跟踪/新增的公开代码、DDL、配置、脚本和文档SHA-256，存于artifacts/m6-final/final-source-manifest.json；同目录final-source.tar.gz冻结精确源码以便本机复盘。不包含.local、凭据、大型运行日志或企业材料，不代替git提交。

[UNKNOWN] 跨主机HA、Redis主从/Cluster、长期峰值、公平调度、完整Docker/Linux、所有组件空缓存下载和任意历史清理后的恢复未验收。最后两项部署/保留问题应按实际环境明确合同，不能填成已验证结果。功能完成按有限业务范围与必要正确性门禁裁决，而不把未承诺生产能力无限加入开发。
