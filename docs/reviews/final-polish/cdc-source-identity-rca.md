# CDC实际源身份校验：RCA、最小修复与双实例证据

> **验收记录的公开副本。** 正文保留打磨验收结束时的工作区/未提交事实；其后完整382项实现已提交并封存为 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)。本次仅发布文档和真实截图，不修改该标签或业务代码。可下载的是 [脱敏验证摘要](../../evidence/final-polish-verification.md)、[封存源码清单](../../evidence/source-manifest-v1.0.0-final.json)和 [真实截图](screenshots.md)；原始运行数据与日志 [留在本地](../../evidence/index.md#final-polish)。

最终结论：[CODE/RUNTIME] 默认捕获、受管捕获与Kafka迁移的实际TCP源UUID预检已与可选投影Check解耦，并在Bootstrap、Checkpoint持久化及快照发布之前完成。真实双实例异源请求被拒绝，原Checkpoint/旧迁移边界及Kafka末端不变。没有复现或声称发生过异源数据污染。

## 1. 原始事实与风险

[CODE] 审计基线的Capture.VerifySource查询StateStore.DB的UUID、ROW/FULL、列元数据及日志保留，但实际TCP复制端点verifyCaptureEndpoint仅在Check非空时执行。CLI只有受管投影设置managed.Check，默认路径为空。状态DSN和CDC_ADDR是两个独立配置来源。

[CODE] 更早的初始化顺序也有缺口：默认Run先Bootstrap，再VerifySource；Bootstrap会取CurrentPosition、保存未完成Checkpoint、发布状态快照、标记完成。即使只删除VerifySource中的条件判断，失败前也可能已安装进度或发布快照。因此本次修复同时调整了调用顺序。

[INFER] 状态库A、复制端点B错配时，原实现不能保证在捕获前拒绝实际源UUID不同。部分错配会因日志文件、位置、权限或协议错误另行失败，但不能用这些偶然拒绝证明所有路径安全。潜在异源事件及错误身份标注是风险推演；原默认路径的异源污染运行结果仍为UNKNOWN，本轮没有故意污染任何既有演示。

## 2. 修复前后调用顺序

```text
原默认路径
状态DSN连接 → 单捕获锁 → Bootstrap
  → CurrentPosition(A) → SaveCheckpoint(false)
  → Snapshot(A)/Kafka确认 → SaveCheckpoint(true)
→ VerifySource(状态A；Check为空时不查TCP B)
→ BinlogSyncer连接CDC_ADDR

修后默认路径
状态DSN连接 → 单捕获锁 → 读取原Checkpoint
  → 没有Checkpoint时仅在内存取CurrentPosition(A)
→ VerifySource：状态源/配置/日志 + TCP实际端点UUID
→ 同源才Bootstrap/SaveCheckpoint/Snapshot
→ BinlogSyncer连接同一Address/User/Password

修后受管路径
managed.Check → 原完成Checkpoint → 共用VerifySource
→ 不重新Bootstrap → 原位置StartSync

修后迁移路径
原锁/Topic身份 → 现有Kafka CP或旧CP/CurrentPosition
→ 完整复制Config的VerifySource
→ 同源才保存接续CP、Bootstrap和快照
```

## 3. 实际代码与错误语义

| 源码 | 修改与理由 |
| --- | --- |
| internal/syncpipe/capture.go：VerifySource | 实际端点探测不再取决于Check；受管错误仍包裹原ErrTargetMismatch，保留调用方兼容 |
| 同文件：verifyCaptureEndpoint | UUID不同返回可识别的ErrCaptureSourceMismatch（CDC_SOURCE_MISMATCH） |
| 同文件：Run | 先读原CP或取内存位置，再验证实际源，最后才允许Bootstrap；未完成CP也先校验，不从新头覆盖 |
| cmd/ticketpulse-sync/main.go：supervise | 源UUID错配是终止条件，不进入原2秒重试循环 |
| cmd/ticketpulse-sync/migrate.go：migrateKafka | 迁移也会保存CP/Bootstrap；补齐实际Address/User/Password，不能再用空Config的元数据检查对象 |

[CODE] 探测和复制都使用TICKETPULSE_CDC_ADDR/USER/PASSWORD，不从状态DSN替代身份。SQL探测3秒Context和连接读写期限；复制原有10秒读取/心跳/校验设置保留。两者目前都使用明文TCP，没有复制TLS配置；本轮没有新增或移除TLS，也不能因为状态DSN支持TLS就宣称复制连接支持TLS。

[CODE] UUID错配明确停止。默认路径的暂时连接/探测失败返回错误、不会Bootstrap，原监督器可重试；这与“已确认UUID不同”的永久拒绝区分。受管模式保留原目标兼容错误分类。失败可能留下失败心跳、空Topic或管道身份登记，但没有新的源Checkpoint、快照/业务消息或复制流；这些控制信息不是业务效果。

## 4. 真实双实例验证

[RUNTIME] A为本项目已核验MySQL33318，UUID[源UUID-A已脱敏]；B为本轮单独初始化的MySQL33319，UUID[源UUID-B已脱敏]。B有独立datadir、socket、marker及PID，固定回环地址；没有复制业务库或把错误事件注入旧演示。归属见[原始身份](../../evidence/index.md#final-polish)。

| 场景 | 实际结果 | 证据入口 |
| --- | --- | --- |
| 默认同源首次启动 | Bootstrap完成，真实用户提交版本2被捕获并确认 | TestFinalPolishCDCDefaultSameSourceAndRestart |
| 默认同源已有CP重启 | 原UUID/文件/位置未被重置，版本3继续捕获 | 同测试第二轮 |
| 默认A状态/B复制，未初始化 | CDC_SOURCE_MISMATCH，CP仍不存在，Kafka末端向量不变 | DefaultMismatchBeforeBootstrap/fresh |
| 默认A/B，未完成CP | 原CP的UUID/文件/位置/完成状态不变，无快照或业务发布 | 同测试/incomplete |
| 默认A/B，已完成CP | 原CP不变，异源拒绝 | 同测试/completed |
| 真实受管Check同源 | 原受管worker启动、进度恢复及身份损失拒绝合同通过 | TestM403AManagedExistingWorkersResumeAndLateIdentityLoss |
| 真实受管Check异源 | 同时可识别SourceMismatch及原TargetMismatch，CP/末端不变 | TestFinalPolishCDCManagedRealCheckRejectsSecondSource |
| 默认捕获真实CLI异源 | 在8秒有界进程窗口内退出，不无限重试，无CP/消息 | CDCCLIMismatchStopsWithoutCheckpoint/capture |
| 迁移真实CLI，无CP，异源 | 退出且不安装CP、不发布快照 | 同测试/migration-fresh |
| 迁移真实CLI，保留旧边界，异源 | 原旧CP不变，新Kafka CP不存在，末端不变 | 同测试/migration-legacy |
| 正常旧边界接续与重复迁移 | 原边界保留，正常捕获后续版本并重放 | TestM2KafkaCutoverRetainsLegacyBoundaryAndConcurrentWrites |

上述不是Mock UUID比较。默认/受管/CLI均连接真实B查询实际UUID；受管案例通过真实登记的managed.Check，未用一个空回调代替完整投影控制。正常消息、末端与CP使用真实MySQL/Kafka。最终CDC顶层5项通过（其中包含各阶段子案例），后端定向回归23项通过；不能把子案例与顶层计数重复相加。

最终命令、日志、每个随机schema和结构化CP/Offset在[CDC检查摘要](../../evidence/index.md#final-polish)及[回归摘要](../../evidence/index.md#final-polish)，摘要指向各自时间戳目录。原始第一轮和失败日志保留。

## 5. 直接回归及修复过程

[RUNTIME] 第一次定向回归发现正常migrate-kafka仍创建空复制Config的Capture，新验证会报“invalid CDC source address”。这是本轮引入的直接调用方回归，随后补齐迁移配置并通过正常接续及异源CLI门禁；没有删掉或跳过该原测试。

[RUNTIME] 列表模型新增字段后，原测试的位置字面量导致一次编译失败，已改为字段名；记录名称首版相关EXISTS/JSON_TABLE在真实MySQL中得到空结果，而未过滤查询与独立LOCATE正常。改为直接关联原冻结修订和胜出RuleID的lateral JOIN后，28条旧名记录按25+3页正确返回。该查询修复属于产品筛选的直接回归，不归因于CDC；未证明数据库内部优化器根因，保留诊断原事实。

## 6. 保证的范围

[CODE/RUNTIME] 本次保证每次默认捕获、受管捕获及迁移启动时，实际配置的TCP源与原状态源UUID一致后才进入初始化/捕获持久动作。正常恢复仍沿原CP，Topic身份、日志保留、事务全部发布确认后推进CP等合同保留。

[UNKNOWN] 探测连接关闭后，复制会建立另一条连接；任意DNS、代理或端点在检查之后切换，以及运行中连接被重定向，不属于一次启动预检的已证明防护。没有同连接fencing、GTID切主、跨主机HA或新的源切换协议。不把本次修复写成任意运行期间源变化绝不会发生。

[INFER] 用户误配置被明确拒绝是必要正确性防护，不是新的高可用亮点。本轮结束该修复范围，不继续扩架构。
