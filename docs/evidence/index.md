# 公开证据与本地保留材料

公开材料包括完整审计正文、HTML、真实页面、评分矩阵及脱敏的验证摘要。未公开材料包括凭据、运行标记、数据库行、消息正文、Checkpoint/Offset向量、原始日志、二进制、源码压缩包和大规模实验资产。旧文档的原始证据链接指向本目录，表示“原件本地保留”，不表示原件可从GitHub下载。

公开副本不能替代原始数据的独立复验；无法公开复验的具体运行事实应按原报告RUNTIME历史口径阅读，不能升级为生产承诺。本次未重跑历史性能实验。

| 可公开复核内容 | 入口 |
| --- | --- |
| 完整Final Review、技术深度、风险、学习路线 | [审计报告](../reviews/final-review/TicketPulse-Final-Review.md) |
| 三角色114步审计记录及控制耗时 | [体验记录](../reviews/final-review/role-experience.md) |
| 最终打磨及CDC RCA | [交付](../reviews/final-polish/Final-Polish-Delivery.md)、[RCA](../reviews/final-polish/cdc-source-identity-rca.md) |
| 真实截图及优化对照 | [审计57张](../reviews/final-review/screenshots.md)、[打磨46张](../reviews/final-polish/screenshots.md)、[对照](../reviews/final-polish/comparison.md) |
| 最终已有回归摘要 | [验证摘要](final-polish-verification.md) |
| 382项封存源码 | [逐文件清单](source-manifest-v1.0.0-final.json) |
| 截图原件与脱敏副本关联 | [SHA-256及遮挡坐标](screenshot-provenance.json) |

<a id="cdc-consumer-joint-20261124T175030Z"></a>

## cdc-consumer-joint-20261124T175030Z

原始材料本地保留，未上传。公开可读说明：[完整审计证据矩阵](../reviews/final-review/evidence-matrix.md)。

原引用标签（用于原件定位，非下载列表）：

`artifacts/cdc-consumer-joint-20261124T175030Z/decision.json`、`artifacts/cdc-consumer-joint-20261124T175030Z/factorial-comparison.json`。

<a id="cdc-producer-linger-20261124T140513Z"></a>

## cdc-producer-linger-20261124T140513Z

原始材料本地保留，未上传。公开可读说明：[完整审计证据矩阵](../reviews/final-review/evidence-matrix.md)。

原引用标签（用于原件定位，非下载列表）：

`artifacts/cdc-producer-linger-20261124T140513Z/decision.json`。

<a id="demo-01"></a>

## demo-01

原始材料本地保留，未上传。公开可读说明：[完整审计证据矩阵](../reviews/final-review/evidence-matrix.md)。

原引用标签（用于原件定位，非下载列表）：

`demo-report.md`、`step-matrix.json`、`本轮预演记录`。

<a id="demo-02"></a>

## demo-02

原始材料本地保留，未上传。公开可读说明：[demo-02交付](../demo-02-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`environment.json`、`failure-index.json`、`传播复核`、`停止记录`、`执行日志`、`收尾观察`、`无密码提示的登录页`、`旧游标 409`、`最终 results 目录`、`模拟维护提示`、`浏览器报告`、`浏览器离线提示`、`源数据检查`、`证据索引`、`重新搜索的第一页`。

<a id="es-refresh-sustained-20261122T000757Z"></a>

## es-refresh-sustained-20261122T000757Z

原始材料本地保留，未上传。公开可读说明：[完整审计证据矩阵](../reviews/final-review/evidence-matrix.md)。

原引用标签（用于原件定位，非下载列表）：

`artifacts/es-refresh-sustained-20261122T000757Z/decision.json`。

<a id="final-polish"></a>

## final-polish

原始材料本地保留，未上传。公开可读说明：[最终打磨及CDC RCA](../reviews/final-polish/Final-Polish-Delivery.md)、[脱敏验证摘要](final-polish-verification.md)。

原引用标签（用于原件定位，非下载列表）：

`CDC检查摘要`、`cdc.json`、`final-race.log`、`final-source.tar.gz`、`final-vet.log`、`module-verify.log`、`polish.diff`、`regression.json`、`runtime/ui-steps.json`、`原始工作区快照`、`原始身份`、`回归摘要`、`完整性记录`、`文件变更清单`。

<a id="final-review"></a>

## final-review

原始材料本地保留，未上传。公开可读说明：[完整审计](../reviews/final-review/TicketPulse-Final-Review.md)、[原证据编号/摘要](../reviews/final-review/evidence-index.md)。

原引用标签（用于原件定位，非下载列表）：

`E01-matrix-summary.json`、`E02-proof-vector.json`、`E03-fault-matrix.json`、`E04-results.json`、`E05-final-status.json`、`E06-results.json`、`E07-summary.json`、`E08-summary.json`、`E09-ab-result-check.json`、`E10-permission-summary.json`、`E11-verification.json`、`E12-decision.json`、`E13-factorial-comparison.json`、`E14-decision.json`、`E15-decision.json`、`E16-TestM601AutomationConfigCookieCSRFAndTenant-config-http.json`、`E17-TestM603ActualRedisRestartRetainsInputAndResetsBurst-redis-real-restart.json`、`E18-TestM603RetryBudgetRetainsUnfinishedInput-retry-budget.json`、`E19-TestM602RealIndirectLoopReplayAndRestart-loop-restart.json`、`E20-TestM602NewLegacyAndIsolationPayloadImmutability-new-legacy.json`、`E21-TestM601KafkaCDCOffsetAndPostCommitRecovery-cdc-kafka.json`、`E22-TestM602RealDepthMissingIdentitySnapshotAndSourceIsolation-depth-isolation.json`、`E23-TestM601PriorityNoMatchAndInvalidTargetTerminal-terminal-boundaries.json`、`E24-TestM601ActualSIGKILLAtomicCommitBoundaries-SIGKILL.json`、`E25-TestM601InstalledMetadataLossAndPipelineFailClosed-metadata-loss.json`、`E26-TestM602ActualAPI_CDCAutoProcessRestartAndReplay-actual-process-restart.json`、`E27-TestM601CLIIsolationReplayRetainsOriginalBytes-isolation-cli.json`、`E28-TestM603RedisFailureKeepsOffsetAndProtectsMySQL-redis-outage.json`、`E29-distributed-rate.json`、`E30-redis-oom.json`、`E31-algorithm-governance.json`、`E32-TestM601ConfigFreezeDisablePermissionAndStaleInput-freeze.json`、`E33-TestM601AtomicRollbackUnknownCommitAndConcurrentReplay-fresh-race.json`、`E34-TestM601InstallationRetainsFreezeAndNoSilentRepair-installation.json`、`E35-TestM601AtomicRollbackUnknownCommitAndConcurrentReplay-atomic.json`、`E36-disabled-bounded-fullchain.json`、`E37-none-complete-sql-audit.json`、`E38-token-bounded-fullchain.json`、`E39-token-complete-sql-audit.json`、`E40-disabled-complete-sql-audit.json`、`E41-none-bounded-fullchain.json`、`E42-http-100000-c50-summary.json`、`E43-http-100000-c50-warmup-summary.json`、`E44-transport-steady-D-mix-c50-result.json`、`E45-final-steady-D-mix-c50-result.json`、`E46-transport-steady-A-mix-c200-result.json`、`E47-final-steady-A-mix-c200-result.json`、`HEAD至工作区Diff`、`evidence/cdc-default-source-check.json`、`evidence/ddl-inventory.json`、`evidence/final-integrity.json`、`evidence/registry.json`、`race-current.log`、`产品补全Diff`、`停止证明`、`冻结清单比较`、`初始Git状态`、`初始源码清单`、`正常网络元数据`、`运行归属`。

<a id="m1-03"></a>

## m1-03

原始材料本地保留，未上传。公开可读说明：[m1-03交付](../m1-03-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`协作演示`、`完整 Diff`、`本轮基线`、`独立 SQL 回读`、`迁移证据`、`逐文件哈希及代码量`。

<a id="m1-04"></a>

## m1-04

原始材料本地保留，未上传。公开可读说明：[m1-04交付](../m1-04-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`Chrome 总结果`、`HTTP 结果`、`代码量`、`基线清单`、`完整 Diff`、`完整日志`、`工作区结果`、`工作台截图`、`执行摘要`、`测试库清理`、`登录截图`、`结果`、`跨团队详情`、`迁移结果`、`重启会话`。

<a id="m2-01"></a>

## m2-01

原始材料本地保留，未上传。公开可读说明：[m2-01交付](../m2-01-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`75 文件源码压缩包`、`changes.patch`、`变更清单`、`基线清单`、`时延原始数据`、`最终验证记录`、`运行核对`。

<a id="m2-02"></a>

## m2-02

原始材料本地保留，未上传。公开可读说明：[m2-02交付](../m2-02-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`Kafka 环境证据`、`changes-manifest.json`、`changes.patch`、`collaboration-demo.json`、`timing.json`、`verification-summary.json`、`业务状态`、`完整源码基线`、`文件哈希`、`演示对账`、`验证汇总`。

<a id="m3-01"></a>

## m3-01

原始材料本地保留，未上传。公开可读说明：[m3-01交付](../m3-01-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`analytics-desktop-prd.png`、`changes-manifest.json`、`changes.patch`、`demo-reconciliation.json`、`integration-analytics.log`、`m2-complete-source.tar.gz`、`smoke-analytics-result.json`、`浏览器结果`。

<a id="m4-01"></a>

## m4-01

原始材料本地保留，未上传。公开可读说明：[m4-01交付](../m4-01-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`保留结果`、`故障验收入口`、`最终回归目录`、`最终演示对账`、`独立 CLI 验证`。

<a id="m4-02"></a>

## m4-02

原始材料本地保留，未上传。公开可读说明：[m4-02交付](../m4-02-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`401`、`402`、`403`、`57 个无损压缩文件`、`89 PASS / 0 FAIL`、`ACK 核对`、`Broker 拒绝日志`、`CDC`、`CK 消费`、`ES 消费`、`Follower 状态`、`JSONL`、`Python`、`Quorum 状态`、`artifacts/m4-02/matrix-summary.json`、`closeout`、`matrix-summary.json`、`race`、`vet`、`两成员与 Offset`、`事务重放`、`保全清单`、`修正前日志`、`修正后的结果`、`全量源/目标原始导出`、`内部 Topic 元数据`、`初始状态`、`协调器字节码`、`单元`、`原因记录`、`原始消息`、`原始结果汇总`、`原实现`、`发行包哈希`、`哈希清单`、`基线归档`、`复制位置`、`完整 Diff`、`定向修正复验`、`定向验收`、`实际 Topic 配置`、`审计结果`、`收尾记录`、`文件清单`、`时间线`、`最终 Kafka 实现`、`最终原始状态`、`最终回归`、`检查点与错误`、`每次尝试`、`汇总`、`测试清单`、`源 Topic 身份`、`演示 Topic 状态`、`演示数据保全`、`矩阵原始日志`、`结果`、`资源采样`、`身份拒绝`、`重建结果`、`首次回归`、`验证结果`、`高水位完成处理`。

<a id="m4-03a"></a>

## m4-03a

原始材料本地保留，未上传。公开可读说明：[m4-03a交付](../m4-03a-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`Diff 核验`、`coverage.json`、`drain-race.json`、`file-manifest.json`、`focused/integration.log`、`internal-progress.json`、`managed-workers.json`、`prepared.json`、`previous-evidence-preservation.json`、`process-crash.json`、`regression/integration.log`、`syncpipe-integration.log`、`target-and-cursor.json`、`原始源码归档`、`完整 Diff`、`实施前哈希清单`、`收尾检查`、`最终哈希清单`、`最终源码归档`、`验收汇总`。

<a id="m4-03b"></a>

## m4-03b

原始材料本地保留，未上传。公开可读说明：[m4-03b交付](../m4-03b-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`B私有服务收尾`、`MySQL回归`、`Python`、`after-resume.json`、`artifact-manifest.json`、`baseline-git-status.txt`、`baseline-source-manifest.json`、`cli-commands.json`、`closeout.json`、`diff-verification.json`、`drained-and-pinned.json`、`empty-group.json`、`environment-closeout/`、`environment.json`、`fault-matrix.json`、`file-manifest.json`、`final-git-status.txt`、`final-source-manifest.json`、`final-source.tar.gz`、`full.diff`、`gold.json`、`handoff.json`、`independent-failure-state.json`、`integration.log`、`pre-m4-03b-source.tar.gz`、`preservation目录`、`previous-evidence-manifest.json`、`previous-evidence-preservation.json`、`progress-failure-and-recovery.json`、`protocol.json`、`race`、`real-partition-errors.json`、`real-timeout-before-retry.json`、`rebalance.json`、`recovery-isolation.json`、`runs/`、`source/`、`syncpipe回归`、`target-status.json`、`test-summary.json`、`vet`、`writer-ownership.json`、`专项`、`专项日志`、`基础专项`、`故障目录`、`演示保留证据`。

<a id="m4-03c1"></a>

## m4-03c1

原始材料本地保留，未上传。公开可读说明：[m4-03c1交付](../m4-03c1-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`baseline-source-manifest.json`、`baseline-source.tar.gz`、`closeout.json`、`diff-verification.json`、`fault-matrix.json`、`file-manifest.json`、`full-reconcile.json`、`preflight-source.json`、`previous-evidence-manifest.json`、`previous-evidence-preservation.json`、`primary-proof.json`、`proof-vector.json`、`source-facts.json`、`test-summary.json`、`主实验日志`、`完整Diff`、`日志`、`最终源码归档`。

<a id="m4-03c2"></a>

## m4-03c2

原始材料本地保留，未上传。公开可读说明：[m4-03c2交付](../m4-03c2-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`090437-read-control`、`090718-foundations`、`091215-handoff`、`091715-focused`、`091715-focused/integration.log`、`092505-regression`、`092750-static/python-tests`、`092750-static/unit-race`、`092750-static/vet`、`api-drain.json`、`api-ready.json`、`baseline-source-manifest.json`、`baseline-source.tar.gz`、`closeout.json`、`demo-processes-after-private-stop.json`、`demo-progress-preservation.json`、`diff-verification.json`、`fault-matrix.json`、`file-manifest.json`、`final-source-facts.json`、`final-source.tar.gz`、`fresh-proof.json`、`full.diff`、`preflight-source.json`、`previous-evidence-preservation.json`、`private-application-closeout.json`、`proof-vector.json`、`source-facts.json`、`source-offset-preservation.json`、`stop.json`、`syncpipe`、`test-summary.json`。

<a id="m4-03c3"></a>

## m4-03c3

原始材料本地保留，未上传。公开可读说明：[m4-03c3交付](../m4-03c3-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`additional-tagged-vet.log`、`api-drain.json`、`api-ready.json`、`api-resumed.json`、`artifact-manifest.json`、`artifacts/m4-03c3/fault-matrix.json`、`artifacts/m4-03c3/proof-vector.json`、`baseline-source-manifest.json`、`baseline-source.tar.gz`、`closeout.json`、`demo-process-preservation.json`、`demo-progress-preservation.json`、`diff-verification.json`、`failed-attempt-index.json`、`fault-matrix.json`、`file-manifest.json`、`final-source-facts.json`、`final-source-manifest.json`、`final-source.tar.gz`、`fresh-rollback-proof.json`、`frozen-contract-preservation.json`、`full-reconcile.json`、`full.diff`、`historical-evidence-restoration.json`、`historical-preservation.json`、`legacy-raw-fetch-offsets.json`、`live-api-ready.json`、`live-api-resumed.json`、`live-operation-timeline.json`、`preflight-source.json`、`preserved-live-observation.json`、`previous-evidence-preservation.json`、`primary-roundtrip.json`、`process-preservation.json`、`proof-vector.json`、`refusal-matrix.json`、`replay-idempotence.json`、`requirement-matrix.json`、`retained-live-summary.json`、`secondary运行`、`sigkill-state-timeline.json`、`source-offset-preservation.json`、`test-index.json`、`test-summary.json`、`位置向量`、`停止观察`、`原始FetchOffsets`、`原演示核验`、`基线归档`、`拒绝状态`、`最终归档`、`本轮目录`、`追平与恢复状态`。

<a id="m5-01"></a>

## m5-01

原始材料本地保留，未上传。公开可读说明：[m5-01交付](../m5-01-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`10万统计单查询`、`M5-01 恢复状态`、`M5-01 硬件`、`MySQL文件资源`、`final-component-metrics.json`、`http-summary.json`、`reproduce.md`、`完整审计`、`最终演示保护检查`、`独立CK配置`、`硬件和预算`、`规模预算决定`、`连接池调查`、`重建最终数据`。

<a id="m5-02"></a>

## m5-02

原始材料本地保留，未上传。公开可读说明：[m5-02交付](../m5-02-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`artifact-manifest.json`、`artifacts/m5-02/recovery/final-status.json`、`artifacts/m5-02/sql/repeated-ab/results.json`、`closeout.json`、`conclusions.json`、`diff-verification.json`、`failures.json`、`file-manifest.json`、`full.diff`、`integration.log`、`race`、`remaining-risks.json`、`reproduce.md`、`timeline`、`冻结期 HTTP`、`分类与结果`、`原始请求`、`原计划`、`原资源`、`合理资源`、`团队核对`、`备选计划`、`复制日志`、`复制说明`、`完整 Diff`、`当前状态计划`、`恢复`、`恢复期 HTTP`、`成本合计`、`搜索证据`、`旧证据完整性`、`最终 vet`、`最终任务`、`最终单测`、`最终独立审计`、`最终端口`、`杀进程`、`正式 SQL 计划`、`正式恢复结果`、`汇总`、`演示完整性`、`物理审计`、`独立核对`、`生产查询计划`、`聚合失败`、`证据恢复说明`、`进程结果`、`逐用例汇总`、`逐页汇总`、`逐页进度`、`重复 A/B`、`阶段汇总`。

<a id="m5-03"></a>

## m5-03

原始材料本地保留，未上传。公开可读说明：[m5-03交付](../m5-03-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`10 万工单稳态、尾延迟与内存`、`Merge 原始证据`、`Part 审计`、`ab`、`all-results`、`artifact-manifest`、`artifacts/m5-03/closeout-steady/http-100000-c20/summary.json`、`artifacts/m5-03/closeout-steady/http-100000-c50/summary.json`、`artifacts/m5-03/closeout-steady/http-100000-c50/warmup-summary.json`、`artifacts/m5-03/sql/final-plans/results.json`、`artifacts/m5-03/steady/http-single-100000-c50/summary.json`、`closeout`、`combined-results`、`diff-verification`、`failures`、`failures.json`、`file-manifest`、`final-plans`、`full.diff`、`merge`、`original`、`regression`、`remaining-risks`、`reproduce`、`steady`、`两轮 1 万工单 HTTP 对照`、`全部计划与 CPU`、`全部运行`、`冻结验证`、`分解压测`、`原 SQL`、`原基准`、`原计划`、`失败实验`、`执行计划与成本`、`数据 manifest`、`最终`、`最终 120 秒 HTTP`、`最终 SQL`、`最终回归`、`最终独立审计`、`最终稳态`、`最终预算停止`、`正式`、`独立全量审计`、`真实生命周期`、`补充 A/B`、`长测`。

<a id="m5-04"></a>

## m5-04

原始材料本地保留，未上传。公开可读说明：[m5-04交付](../m5-04-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`10 万完整遍历`、`A/B 汇总`、`CSV`、`JSON`、`M4 状态与恢复证据`、`artifacts/m5-04/correctness/ab-result-check.json`、`artifacts/m5-04/live/permission-summary.json`、`artifacts/m5-04/performance/final-steady-A-mix-c200/result.json`、`artifacts/m5-04/performance/final-steady-D-mix-c50/result.json`、`artifacts/m5-04/performance/transport-steady-A-mix-c200/result.json`、`artifacts/m5-04/performance/transport-steady-D-mix-c50/result.json`、`全量核对`、`压缩清单`、`原搜索链路源码`、`后台写入原始数据及提交对账`、`回归日志`、`复现汇总`、`失败/恢复结果`、`完整 Diff`、`完整证据清单`、`执行计划`、`收尾门禁`、`数据 manifest`、`文件清单`、`最终有效设置`、`权限结果`、`正确性 A/B`、`深页原始结果`、`混合读写原始结果`、`源码基线清单`、`演示保留证据`、`环境证据`、`用例清单`、`真实转派/成员原始负载`、`第一次归因`、`第二次归因`、`计划证据`、`连接复用对照`、`选择性定义`、`逐字节Diff还原校验`。

<a id="m6-final"></a>

## m6-final

原始材料本地保留，未上传。公开可读说明：[m6-final交付](../m6-final-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`20261203T121422.509104Z-experiment`、`8项补跑`、`M6摘要`、`M6日志`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601ActualSIGKILLAtomicCommitBoundaries-SIGKILL.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601AtomicRollbackUnknownCommitAndConcurrentReplay-atomic.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601AtomicRollbackUnknownCommitAndConcurrentReplay-fresh-race.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601AutomationConfigCookieCSRFAndTenant-config-http.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601CLIIsolationReplayRetainsOriginalBytes-isolation-cli.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601ConfigFreezeDisablePermissionAndStaleInput-freeze.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601InstallationRetainsFreezeAndNoSilentRepair-installation.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601InstalledMetadataLossAndPipelineFailClosed-metadata-loss.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601KafkaCDCOffsetAndPostCommitRecovery-cdc-kafka.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM601PriorityNoMatchAndInvalidTargetTerminal-terminal-boundaries.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM602ActualAPI_CDCAutoProcessRestartAndReplay-actual-process-restart.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM602NewLegacyAndIsolationPayloadImmutability-new-legacy.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM602RealDepthMissingIdentitySnapshotAndSourceIsolation-depth-isolation.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM602RealIndirectLoopReplayAndRestart-loop-restart.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM603ActualRedisRestartRetainsInputAndResetsBurst-redis-real-restart.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM603RedisFailureKeepsOffsetAndProtectsMySQL-redis-outage.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/TestM603RetryBudgetRetainsUnfinishedInput-retry-budget.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/algorithm-governance.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/distributed-rate.json`、`artifacts/m6-final/runs/20261203T120655.583547Z-m6/ticketpulse_m6_evidence_dir/redis-oom.json`、`artifacts/m6-final/runs/20261203T121422.509104Z-experiment/ticketpulse_m6_evidence_dir/TestM6FinalBoundedFullChain/disabled-bounded-fullchain.json`、`artifacts/m6-final/runs/20261203T121422.509104Z-experiment/ticketpulse_m6_evidence_dir/TestM6FinalBoundedFullChain/disabled-complete-sql-audit.json`、`artifacts/m6-final/runs/20261203T121422.509104Z-experiment/ticketpulse_m6_evidence_dir/TestM6FinalBoundedFullChain/none-bounded-fullchain.json`、`artifacts/m6-final/runs/20261203T121422.509104Z-experiment/ticketpulse_m6_evidence_dir/TestM6FinalBoundedFullChain/none-complete-sql-audit.json`、`artifacts/m6-final/runs/20261203T121422.509104Z-experiment/ticketpulse_m6_evidence_dir/TestM6FinalBoundedFullChain/token-bounded-fullchain.json`、`artifacts/m6-final/runs/20261203T121422.509104Z-experiment/ticketpulse_m6_evidence_dir/TestM6FinalBoundedFullChain/token-complete-sql-audit.json`、`flow.log`、`governance.log`、`ticketpulse_m6_evidence_dir`、`元数据补验`、`共享速率`、`关闭证明`、`原完整日志`、`同步日志`、`并发日志`、`往返日志`、`恢复证明`、`摘要`、`最终检查`、`标签/JS检查`、`浏览器结果`、`算法JSON`、`证据`、`静态摘要`、`项目证据`。

<a id="m6-product-20261205"></a>

## m6-product-20261205

原始材料本地保留，未上传。公开可读说明：[完整审计证据矩阵](../reviews/final-review/evidence-matrix.md)。

原引用标签（用于原件定位，非下载列表）：

`Kafka`、`MySQL`、`artifacts/m6-product-20261205/runtime-final/verification.json`、`final-source.tar.gz`、`product.diff`、`source-manifest.json`、`定向日志`、`最终浏览器报告`、`结构化证据`、`通知集成日志`、`验证摘要`。

<a id="release-01"></a>

## release-01

原始材料本地保留，未上传。公开可读说明：[release-01交付](../release-01-delivery.md)。

原引用标签（用于原件定位，非下载列表）：

`git-commit.json`、`release-report.md`、`历史进程记录`、`暂存检查`、`本轮证据目录`、`独立环境索引`、`私有值比对`、`纳入清单`。
