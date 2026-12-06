# Final Polish：已有验证的脱敏摘要

[RUNTIME（历史）] 以下来自2026-12-06已完成验收的原日志。本次文档发布没有重跑后端、故障或性能实验。原日志、环境、行数据与位点留在本地；这里只提取顶层测试名、结果、耗时和原日志SHA-256，不提供原始运行数据。

## cdc：5顶层PASS

原命令退出码：0。原日志SHA-256：`8ae72bc0d07b11b645113ec4055e9bbcc873a7ccd20084fcf9630db8d1809629`。子场景不重复计数。

| 测试 | 结果 | 原记录耗时 |
| --- | --- | --- |
| TestFinalPolishCDCDefaultSameSourceAndRestart | PASS | 0.71s |
| TestFinalPolishCDCDefaultMismatchBeforeBootstrap | PASS | 1.87s |
| TestFinalPolishCDCManagedRealCheckRejectsSecondSource | PASS | 1.66s |
| TestFinalPolishCDCCLIMismatchStopsWithoutCheckpoint | PASS | 2.36s |
| TestM403AManagedExistingWorkersResumeAndLateIdentityLoss | PASS | 4.39s |

## regression：23顶层PASS

原命令退出码：0。原日志SHA-256：`582ee79c01ce640fd13c3eec7f9d695fb6fd1cf3c0194fc777f836c9b8e9d30a`。子场景不重复计数。

| 测试 | 结果 | 原记录耗时 |
| --- | --- | --- |
| TestM3PRDTenTicketsRealCDCAndHistoricalInitialization | PASS | 4.77s |
| TestM3PartialWritesPreACKInterruptionAndIndependentConsumers | PASS | 3.24s |
| TestM602RealIndirectLoopReplayAndRestart | PASS | 0.95s |
| TestM602RealDepthMissingIdentitySnapshotAndSourceIsolation | PASS | 0.72s |
| TestM601UserAndAutoConcurrentVersionFence | PASS | 0.63s |
| TestM601ReceiptCollisionRollsBackStagedEffect | PASS | 0.63s |
| TestM601AtomicRollbackUnknownCommitAndConcurrentReplay | PASS | 0.54s |
| TestM601ConfigFreezeDisablePermissionAndStaleInput | PASS | 0.63s |
| TestM601KafkaCDCOffsetAndPostCommitRecovery | PASS | 0.65s |
| TestFinalPolishListFiltersBeforePagination | PASS | 0.14s |
| TestFinalPolishRecordsFrozenFiltersAndBounds | PASS | 0.67s |
| TestFinalPolishDefaultDemoNotifyDoesNotCompeteWithStart | PASS | 0.64s |
| TestM2KafkaCutoverRetainsLegacyBoundaryAndConcurrentWrites | PASS | 1.38s |
| TestM2KafkaPartialPublicationAndCheckpointReplay | PASS | 1.14s |
| TestM2KafkaPartitionsFailureHoleAndGroupRebalance | PASS | 3.55s |
| TestM6ProductNotificationCurrentVersionRedisAndInflight | PASS | 0.95s |
| TestM6ProductStateTriggersUseDomainHistory | PASS | 0.58s |
| TestM6ProductLegacyFrozenSetSurvivesUpgrade | PASS | 0.51s |
| TestM6ProductNotificationActualSIGKILL | PASS | 0.63s |
| TestM6ProductNotificationAtomicReplayAndReceiptConflict | PASS | 0.58s |
| TestM6ProductNotificationIsolationAndCurrentPermission | PASS | 0.51s |
| TestM6ProductNotificationFreezeStateAndHTTP | PASS | 4.53s |
| TestM6ProductNotificationRealKafkaOffsetRecovery | PASS | 0.73s |

## 其余已有门禁与观察

原交付记录race、vet/module和3项前端纯语义测试通过；具体范围及未覆盖条件见[完整交付](../reviews/final-polish/Final-Polish-Delivery.md)。真实Chrome验收涵盖三角色、认领通知不增版本、真实409、合法搜索游标往返、原冻结名称、CAS和权限。一次UUID启动预检不能证明检查后任意代理/DNS切换防护；单机组件实验不能证明生产HA。
