## 10. 最终源码学习路线

> **历史审计的公开副本（2026-12-06，Final Polish 之前）。** 下文的373项清单、未提交状态、UX01–UX08及SRC01结论保留审计当时事实；当前382项正式版本已封存为 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)。后续修复及真实验收见 [Final Polish](../final-polish/Final-Polish-Delivery.md)。公开副本只脱敏和修复链接，未删除负面实验、UNKNOWN或架构限制。历史源码行号保留在文字中；源码链接定位封存文件，行号可能因后续修复变化。原始日志、运行数据、源码压缩包及大规模实验资产均 [留在本地](../../evidence/index.md#final-review)，不作为公开下载承诺。

目标是脱离报告独立说明“输入如何成为持久事实、失败后从哪里恢复、每条承诺的边界在哪里”。以下是学习依赖顺序，不是新功能计划，也不安排新的大规模实验。伪代码是当前调用链的简化，省略字段/错误细节，不能作为替代实现。

### 10.1 掌握层级与依赖

| 层级 | 范围 | 离开报告时必须能做的事 |
| --- | --- | --- |
| 必须掌握 | Go取消/并发所有权、身份与当前权限、MySQL事务/版本、CDC提交边界、Kafka位置、Auto冻结/回执、因果保护；简历中出现的ES/CK主线 | 写事务/消费伪代码；区分提交不明与未提交；根据原始数据库/Offset判断一次失败；回答每项五层追问 |
| 建议掌握 | ES候选预算/游标、CK计划/内存、Redistoken/GCRA、Snapshot+Tail、诊断和实验口径 | 能解释性能因果、读写放大和替代；准确说明未通过场景 |
| 了解即可 | A/B进程证明细节、完整47表的DDL细节、旧JetStream兼容、所有DEFER插桩内部、组件协议解析库全部实现 | 查到入口，讲清必要限制，不把不了解部分写成核心自研能力 |

顺序：1身份/Go → 2事务业务 → 3已提交CDC → 4Kafka → 5ES/6CK → 7Auto冻结与回执 → 8因果 → 9共享额度 → 10Snapshot/Tail → 11A/B → 12实验与部署总复盘。观察/原始证据阅读贯穿每一步；性能实验方法应在看收益数字之前先掌握。

### 10.2 模块1：请求、身份与Go取消（必须）

业务背景：一个用户只能操作当前有权处理的工单，超时/退出要结束请求工作。真实链：Web fetch → Cookie/Bearer → 当前用户 → 用例 → Store；后台worker另有进程生命周期Context。

入口：[main.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/cmd/ticketpulse/main.go)、[HTTP身份](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/httpapi/api.go)、[Cookie校验](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/httpapi/session.go)、[会话Store](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/session.go)。

```go
ctx := timeout(request.Context(), 10*time.Second)
uid := authenticateCookieOrBearer(ctx, request)
if cookieWrite { requireSameOriginAndCSRF(request) }
current := loadCurrentUser(ctx, uid)
result := executeUseCase(ctx, current, input)
respondMappedErrorOrResult(result)
```

底层原理：随机会话只存SHA-256、bcrypt密码、HttpOnly/SameSite与Origin/CSRF各管不同风险；Context需传到SQL/网络/等待。故障推演：Cookie到期、用户失效、写请求缺Origin、SQL阻塞、浏览器请求超时。取舍：本地HTTP演示默认非Secure，HTTPS部署要显式配置；没有账号管理/登录限流。追问：角色为什么不能从客户端来？Cookie与Bearer的CSRF差别是什么？后台退出心跳为什么有短收尾Context？退出标准：画出每个Context拥有者，不把安全头当登录攻击防护。

### 10.3 模块2：工单状态机与MySQL事务（必须）

业务背景：认领、开始、解决、重开与关闭分别有角色/前置状态；评论也推进版本。真实链：Service校验 → Store动作事务 → 当前身份/目录/工单锁 → 领域转换 → 更新/History → COMMIT。

入口：[领域Service](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/ticket/service.go)、[Create](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/create.go)、[动作事务](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/actions.go)、[生命周期](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/ticket/lifecycle.go)。

```go
tx := beginRC(ctx); defer rollback(tx)
requireWriteGateAndCurrentUser(tx)
catalog := readCatalogForShare(tx)
before := lockTicketForUpdate(tx, id)
after := domainTransition(before, user, expectedVersion)
updateTicketWhereVersion(tx, after, expectedVersion)
insertHistory(tx, before, after, newUserRoot(catalog))
commitOrReportUnknown(tx)
```

底层原理：当前读/行锁、RC、唯一键、CAS版本、复合组织外键与RR请求快照。故障推演：两人同认领；评论先提交后开始；负责人失效重开；创建返回丢失后同request_id不同内容。取舍：创建可重放，动作旧版本冲突是不同合同；编号允许间隙。追问：锁顺序是什么？如何证明History和Ticket同版？COMMIT错误后能否直接重做？退出标准：用本轮101号v2→v3→409时间线解释正确性和体验代价。

### 10.4 模块3：已提交Binlog与Checkpoint（必须）

业务背景：下游应消费已提交的完整业务版本。真实链：go-mysql流 → RowsEvent map → XID/COMMIT → 发布Ticket/History → durable ack → MySQLCheckpoint。

入口：[Capture.Run](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/capture.go)、[Bootstrap](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/snapshot.go)、[StateStore.Checkpoint](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/store.go)。

```go
for event := range binlogStream(ctx, savedPosition) {
  collectBusinessRowsAndSameVersionHistory(event)
  if event.IsRollback() { clearPending() }
  if event.IsCommit() {
    for _, change := range pending { publishAndAwaitAck(ctx, change) }
    saveCheckpoint(ctx, event.CommitPosition)
    clearPending()
  }
}
```

底层原理：提交日志、ROW/FULL、事务标记、日志位置与源UUID，SDK重连缓存非持久位置。故障推演：发布第1条后第2条失败、Checkpoint写失败、断连、UUID变、日志清理。取舍：至少一次可重复；成熟CDC/Outbox可替代应用适配，但不是无成本。追问：为什么不是读到行就发？为什么控制DML不能全忽略IO成本？退出标准：读E01的Checkpoint前后和部分事务物理重复，画出没有丢失空窗的顺序。

### 10.5 模块4：Kafka消费与背压（必须）

业务背景：三个下游独立出错、保留各自位置。真实链：ConsumerClient → PollRecords16 → 分区goroutine → 顺序process/CommitRecords → 暂错回退并Pause → AllowRebalance。

入口：[NewQueue](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/queue.go)、[publish](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/queue.go)、[Consume](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/queue.go)、[错误分类](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/linkerrors/errors.go)。

```go
batch := poll(ctx, 16)
parallelByPartition(batch, func(records []Record) {
  for _, r := range records {
    if err := process(r); err != nil { retainAndPause(r); break }
    commitNextOffset(r)
  }
})
allowRebalanceAfterBoundedBatch()
```

底层原理：acks/ISR/PID序列、组Offset是下一条、分区有序、组重平衡和故障重放。故障推演：下游成功但Offset失败、某分区临时失败、Broker leader死、两个节点连Controller多数一起失效。取舍：逐条提交较贵，批前缀提交扩大重放窗口且历史DEFER。追问：暂停分区是否完全隔离慢任务？RF1的acks=all能承诺什么？退出标准：不用“消息可靠”概括全部边界，能明确区分Kafka投递/组位点/下游内容。

### 10.6 模块5：ES候选、授权与游标（简历提及则必须）

业务背景：旧投影不能让旧团队继续看到工单。真实链：查询校验 → freshness → RR当前授权 → ES候选 → MySQL批量权限/版本 → 返回MySQLsummary和绑定游标。

入口：[Query](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/search/service.go)、[decodeCursor](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/search/service.go)、[Authorized](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/search.go)、[external Put](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/search/elasticsearch.go)。

```go
access := beginRRCurrentAuthorization(ctx, user)
for scanned < 2000 {
  hits := esCandidates(after, adaptiveBatch(scanned, matched))
  current := access.authorizeInOneSQL(hits.IDs())
  appendOnlyAuthorizedSameVersion(hits, current)
  if enoughForPagePlusOne() { return pageAndBoundCursor() }
  if sourceExhausted() { return finalPage() }
}
return SEARCH_TOO_BROAD
```

底层原理：strict external、refresh、稳定排序、search_after、AEAD绑定与请求快照。故障推演：MySQLv4/ESv3、成员撤销、游标换用户/换目标/过期、低授权预算耗尽。取舍：舍精确ES总数/跨页快照，保当前授权；候选更大减少往返但增加过取。追问：加密游标是否保证无遗漏？为何无权限结果不返回ES计数？退出标准：能解释E09中complete=false为何是正确的失败而非“分页都通过”。

### 10.7 模块6：CK首次/当前事实（简历提及则必须）

业务背景：同一工单可多次解决和转派，指标按事件团队/当前团队不同计算。真实链：History映射fact/state → 两次追加 → 独立进度 → Canonical first/latest → Go组装看板。

入口：[AnalysisProjection](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/analytics_consumer.go)、[Canonical](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/analytics/clickhouse.go)、[Service.Query](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/analytics/service.go)、[Gold](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/tests/analytics/prd_gold.json)。

```go
fact, state := validateAndMapCommittedHistory(event)
insertFact(ctx, fact); insertState(ctx, state)
// query semantics, not physical uniqueness
firsts := groupByTicketChooseFirstCreatedAndResolved()
latest := groupByTicketChooseMaxVersionCompleteTuple()
rejectSameBusinessKeyConflictingContent()
return aggregateAfterFirstLatestSelection(firsts, latest, window, teams)
```

底层原理：MergeTree排序、argMinIf/argMax整tuple、NULL、exactdistinct、聚合内存和过滤下推。故障推演：重放、旧版本迟到、fact成功state失败、窗口外首次/窗口内再次解决、50并发内存失败。取舍：不等待merge，不增加持久预聚合，保完整冲突检测。追问：提前WHERE team/status为何会算错？CTE为何5次扫描？退出标准：先手算十工单Gold，再看SQL，不能用SQL结果反造预期。

### 10.8 模块7：Auto配置冻结与原子回执（必须）

业务背景：规则在排队时会变化，副作用不能因重放重复。真实链：用户事务冻结目录revision → Kafka → exact旧集合 → Select → 回执快读 → 当前取消/版本/目标 → 效果与唯一回执。

入口：[SaveAutomation](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/automation_config.go)、[Process](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/auto_consumer.go)、[ExecuteAutomation](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/automation_execute.go)、[autoNotify](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/notifications.go)。

```go
set := loadExactImmutableSet(event.Revision)
winner := selectAtMostOne(set, event.History)
if receiptExists(event.BusinessKey) { return verifyOriginalInput() }
tx := beginRC(ctx)
recheckCancellationUserTicketAndTarget(tx, event, winner)
effect := applyTicketChangeOrTerminalNotification(tx)
insertUniqueFinalReceipt(tx, event.BusinessKey, effect)
if conflict { rollback(tx); return readWinner() }
if commitUnknown { return resolveByDurableReceipt() }
```

底层原理：不可变配置与当前撤销两时间维度、RC/锁/唯一约束、同库效果原子、版本校验、结果不明。故障推演：保存409、普通编辑、停用再启用、效果后回执冲突、COMMIT后SIGKILL、通知接收人权限变化。取舍：每输入一动作，最高并列终态拒绝，不能回退其他规则；notify不写History避免反馈。追问：为什么冻结整个集合？何时能重放，何时必须拒绝？退出标准：区分旧semantics1和新semantics2，不用当前规则名称改写历史。

### 10.9 模块8：有界持久因果（必须）

业务背景：Auto效果回到CDC可能自触发。真实链：用户Root → Auto验证原因果 → Next(path) → History → Binlog → Kafka → 下一执行/终态拒绝。

入口：[causal/cause.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/causal/cause.go)、[Auto身份校验](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/auto_consumer.go)、[History写入](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/history.go)。

```go
requireValidCompleteCause(input)
if pathContains(ruleID, ticketID) { receipt(cycle_detected); return }
if len(path) >= maxDepth { receipt(depth_exceeded); return }
next := appendCopy(path, ruleID, ticketID)
requireBoundedSerializedBytes(next)
persistEffectHistoryWithSameRootParentAndRevision(next)
```

底层原理：稳定摘要、单父链、循环检测与资源延展不同、完整载荷传播。故障推演：path截断、Auto来源无cause、父ExecutionID错、8不同规则长链、新用户评论开新根。取舍：完整path占字节但避免逐层查SQL；禁所有Auto输入更简单但丢多跳。追问：1+D上界为何成立，哪些扩展会破坏它？退出标准：用本轮101号v10→v11→cycle拒绝，指出不存在v12效果，并明确非跨TicketDAG。

### 10.10 模块9：共享额度与GCRA（建议）

业务背景：多个实例不能各拿独立完整桶。真实链：回执快读/因果 → Redis Lua双额度 → 本地slot → 短事务，拒绝回Kafka分区退避。

入口：[flowlimit/redis.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/flowlimit/redis.go)、[token.lua](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/flowlimit/token.lua)、[gcra.lua](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/flowlimit/gcra.lua)、[CLI默认](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/cmd/ticketpulse-auto/main.go)。

```go
now := redisTime()
g, o := prospectiveGlobalAndOrgState(now, weight)
if eitherInsufficient(g, o) { return retryAfterMax(g, o) }
requireSharedConfigSignature()
MSET(globalKey, g, orgKey, o, configKey, signature)
expireAfterQuotaRecovery()
```

底层原理：token恢复、TAT/interval/burst、Lua不交错但不回滚、Cluster同槽与热点、TTL和不确定响应。故障推演：第二Key损坏、OOM、TTL失败、Redis重启、混算法/namespace、事务失败额度浪费。取舍：默认token，GCRA对照，无严格公平/跨故障额度；先额度后slot可能浪费。追问：为什么不退款？Redis配置签名过期与残留桶如何影响切算法？退出标准：手算小桶三次weight申请，解释63/126证据而不称HTTP保护已证明。

### 10.11 模块10：Snapshot+Tail恢复（建议）

业务背景：投影重建要回填和追新变化。真实链：冻结Tail起点 → RR固定输入/items → 写候选 → 独立next_offset → 源barrier向量 → Reconcile。

入口：[rebuild_snapshot.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/rebuild_snapshot.go)、[rebuild_tail.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/rebuild_tail.go)、[reconcile.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/reconcile.go)。

```go
start := kafkaEndVector() // before source snapshot
snapshot := captureRRSourceIntoDurableItems()
applySnapshotWithBusinessVersionDedup(snapshot)
for record := range tail(start) { applyThenSaveOwnNextOffset(record) }
marker := commitSourceBarrier()
waitAllPartitionsForSameMarker(marker)
compareWholeCurrentHistoryAndMetrics()
```

底层原理：重叠/空窗、MVCC/Undo、独立进度、完整内容哈希、源前后变化检测。故障推演：items缺失、目标UUID变、日志起点越过next_offset、SIGKILL中途、源还在改。取舍：复制条目可恢复但大幅读写放大，维护停机全重跑更简单。追问：为什么快照总数相同不够？为什么Lag0不等于源全部发布？退出标准：读十万任务status原始字段，不混用总applied、各分区位置和报告consistent。

### 10.12 模块11：A/B受控切换（了解，作为备用则建议）

业务背景：候选追平后同时切搜索/统计，失败回原目标。真实链：新freeze → 精确proof → 进程排空 → 原子read_selection/revision → 新APIboot观察 → resume；已提交失败走反向操作。

入口：[read_switch_commit.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/read_switch_commit.go)、[read_api_drain.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/read_api_drain.go)、[read_api_ready.go](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/read_api_ready.go)、[readruntime](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/readruntime/process.go)。

```go
freeze := requireNewExactFreeze()
proof := freshMarkerVectorAndReconcile(destination)
requireAllEnumeratedProcessesDrained(proof)
commitReadSelectionAndIncrementRevision()
verifyNewBootHTTPPermissionsAndTarget()
resumeOnlyExactFreezeWithSameOperation()
```

底层原理：状态机/CAS/提交不可撤销、单调修订、合作式锁与请求级fencing差异。故障推演：COMMITTED后API失败、API_READY后进程死、未知writer、旧游标、目标被删除重建。取舍：维护窗口复杂协议 vs 单目标停机重建；ES alias不能统一CK与进度。追问：epoch能否挡迟到ES请求？为什么A→B→A不回revision1？退出标准：先说明同机限制，再说明阶段，不能先说“高可用”。

### 10.13 模块12：实验、诊断与部署总复盘（必须掌握口径，细节建议）

业务背景：失败可能在连接池、MySQL、CDC、Kafka、ES、CK、Auto或浏览器，最后要让别人接得住证据。真实链：固定源码/输入 → 分阶段观测 → 原始日志/计划 → 正确性比较 → 完成率/延迟/资源 → 按归属停止。

入口：[benchseed](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/benchseed/model.go)、[search diagnostics](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/search/diagnostics.go)、[m6_cost_audit.py](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/scripts/m6_cost_audit.py)、[m6_project.py](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/scripts/m6_project.py)、[Makefile](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/Makefile)。

```go
baseline := freezeSourceAndSyntheticWorkload()
raw := readExistingRequestsPlansResourcesAndFaultTimeline()
verifySameOutputAndBusinessVersions(raw)
separateWarmupSuccessErrorTimeoutAndSafetyStop(raw)
deriveThroughputWithActualCompletionWindow(raw)
concludeOnlyMeasuredScenario(); retainFailuresAndUnknowns()
```

底层原理：复合索引计划、内存峰值、连接复用、closed/open-loop、单调时钟、样本偏差与测量扰动。故障推演：只统计Query漏Execute、只看Lag0漏源尾、正式50并发未运行却从预热错误写0fail、局部CDC排空快但端到端慢。取舍：准确原始证据优先于更多压测/更高峰值。追问：如何辨别环境失败/产品错误/实验无效？负向样本如何影响采纳？退出标准：独立重算一组QPS、中位SQL页耗时、422占比和Auto控制写成本，不运行新负载。

### 10.14 脱离报告的自测方式

1. 只看源码和一条合成业务请求，画出所有事务、队列、进度及反馈边界；标明哪些完成证明彼此不能替代。
2. 从注册表随机选一个SIGKILL文件，只看故障前后数据库/Offset，判断哪些效果已提交；再检查测试断言是否吻合。
3. 手算Gold中的首次/再次解决和转派归属，再解释当前SQL为什么保留NULL及冲突。
4. 写出Redis双桶和GCRA两种额度表示，说明拒绝、异常、响应丢失、重启分别会怎样。
5. 给每个复杂机制写一个更简单方案及真实能力损失，允许答案是“不适合小团队”。
6. 用三分钟说明一个核心故事，再接受第7节五层追问；如果需要背报告才能解释错误后的持久状态，尚未达到“必须掌握”。

## 11. 功能冻结评价与本轮收尾

INFER：维持项目功能范围FEATURE_COMPLETE。主要业务链可运行，有限Auto、通知和必要正确性门禁有源码与运行证据；没有本轮严重正确性失败要求整项目退回开发。保留P2产品体验问题及特定场景BLOCKED，不能用冻结状态隐藏局限。

本轮建议的下一步只有源码学习与面试准备。未实现商业产品功能不进入自动开发；发现的交互和文档问题仅记录。本轮没有修改业务代码、增加功能/组件、重开DEFER、做新的大规模性能实验，也没有提交或推送。

RUNTIME：已停止本轮marker拥有的API/CDC/ES/CK/Auto五进程，随机数据、原始实验和审计证据保留。共享组件仍运行，已有18106演示仍可达；不宣称整机所有服务都关闭。Chrome临时网络覆盖已恢复，无viewport覆盖；浏览器临时审计标签按工具清理，不作为长期演示服务交付。

最后源码哈希、Git工作区差异与产物链接检查写入[evidence/final-integrity.json](../../evidence/index.md#final-review)。报告、截图、引用证据和清单均位于仓库外独立目录。原始历史大文件仍在仓库artifacts，本包只复制明确使用的选定证据；参见[evidence/registry.json](../../evidence/index.md#final-review)。

### 11.1 最后调用链复核：默认CDC实际源地址校验缺口

CODE：[Capture.VerifySource](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/capture.go)先查询StateStore.DB的UUID/ROW/FULL/日志保留；实际TCP复制地址的verifyCaptureEndpoint只在Check非空时执行。[CLI](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/cmd/ticketpulse-sync/main.go)仅在受管投影存在时赋managed.Check，默认未管理capture/演示路径没有该UUID预检。复制流随后仍使用独立CDC_ADDR。这是启动校验的真实条件差异，不是本轮发现投影内容已错误。

INFER：若操作者将同步状态DSN与CDC_ADDR错配到两个MySQL，默认路径不能保证先拒绝源UUID不符；某些错配会因file/position/权限等另行失败，但不能据此覆盖所有同文件名/位置可读场景。潜在后果包括异源事件被按状态库身份标注。**正确性风险SRC01/P1（限定错误配置场景）；“默认路径可拒绝任意实际源错配”标为BLOCKED。** 静默异源写入的运行复现为UNKNOWN，本轮没有添加实验或修复。

RUNTIME：本轮原脚本从已验证归属MySQL33318读取CDC_ADDR，状态DSN也是该实例；两张工单内容/版本对账正常。维持已限定的FEATURE_COMPLETE，不将潜在配置风险扩大成已发生的数据错误，也不继续宣称所有路径实际源校验一致。此差异应在面试中主动说明。原始源码条件与哈希在[evidence/cdc-default-source-check.json](../../evidence/index.md#final-review)。

## 12. 二次评审入口

二次评审者可以先读第1/4/6/8/9节判断定位和取舍，再按第7节的调用链独立检查源码；若质疑数字，直接读取原始注册表对应JSON，不先相信旧报告文字。想重现产品观察，可以查看57张完整截图、对应DOM和本轮MySQL/ES/CK事实；想判断没做什么，查看标签/命令/原始失败和UNKNOWN清单。

附录提供完整排名、技术证据矩阵、47表清单、三角色步骤、全部截图目录与原始证据复制清单。它们是本报告组成部分，不能被简历分数替代。
