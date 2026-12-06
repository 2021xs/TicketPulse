# TicketPulse Final Polish：最终缺陷修复与封存交付

> **验收记录的公开副本。** 正文保留打磨验收结束时的工作区/未提交事实；其后完整382项实现已提交并封存为 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)。本次仅发布文档和真实截图，不修改该标签或业务代码。可下载的是 [脱敏验证摘要](../../evidence/final-polish-verification.md)、[封存源码清单](../../evidence/source-manifest-v1.0.0-final.json)和 [真实截图](screenshots.md)；原始运行数据与日志 [留在本地](../../evidence/index.md#final-polish)。

最终状态：**FEATURE_COMPLETE — FINAL_POLISH_VERIFIED**。

2026-12-06，依据Final Review和用户明确授权完成有限体验修复及CDC源身份防护。分支仍为feat/m6-final-automation，HEAD仍为b881aaf04b5d3964a6054ed6dac2e00055718e60；没有提交、推送或创建新架构方向。改动前373项最终源码与产品冻结清单全部匹配，原未提交实现和实验资产保留。

CODE是源码事实；RUNTIME是真实组件/Chrome观察；INFER是有边界的解释；UNKNOWN是未验证。当前工作区才是完整实现，不能用旧HEAD归档冒充最终源码。

## 1. 审计问题修复清单

| 问题 | 最终行为与改动类别 | 验证 |
| --- | --- | --- |
| UX01角色默认页 | 前端：提单人本人列表；工程师自己待处理/处理中；主管原运营分析。合法深链接优先，过期初始路径也保留 | 三角色Chrome及过期工单深链接恢复 |
| UX02任务聚焦 | 前端+原列表最小查询：状态或/权限且，COUNT与分页前过滤；独立待确认、全部分配、已关闭、团队未分配队列入口 | 真实SQL跨页：旧待办在较新关闭工单之后仍返回；Chrome默认页 |
| UX03无意义竞争 | 新默认配置assignee_changed从comment改notify当前负责人；已有集合不迁移。真实409去旧成功提示、保留输入和刷新按钮 | 认领v2→通知仍v2→开始v3；双标签真实旧版本409及草稿恢复 |
| UX04统计同词不同义 | 前端文案：当前业务积压说明待处理+处理中，不含待用户确认/已关闭；同步分区为Kafka消息积压、Offset确认中、重试、隔离 | 原Gold与真实看板；CK SQL字节不变 |
| UX05返回/干预 | 前端：搜索详情按当前用户/工单保存同源搜索地址，恢复关键词/条件/排序/页码/游标；主管快捷原搜索/自动化入口 | 真正第2页往返地址完全相同；失效游标明确重新查询 |
| UX06规则配置 | 前端：纵向ECA原生对话框、独立滚动、头/底取消、四变量实时合成预览；记录主筛选名称/工单号/执行状态，技术信息可展开 | Chrome保存/执行通知、循环解释；旧名称与冻结配置正确 |
| UX07配置冲突 | 前端：读取最新只更新外围卡片，不替换草稿/base；明确应用后再保存CAS；按会话/路由/form实例隔离旧返回 | 双标签409、外围已停用立即更新、延迟读取期间取消/恢复草稿 |
| UX08错误定位 | 前端：通知标题/正文分别报非法变量与长度；样本展开超限仅预览警告，不改变服务器模板可保存语义 | 非法正文明确错误；纯JS边界/字面替换测试 |
| SRC01实际源 | 后端：默认/受管验证与Check解耦；在Bootstrap、CP与快照之前校验实际TCP源；迁移也带完整复制Config | 双MySQL真实拒绝，CLI停止，CP/末端不变，正常恢复通过 |
| DOC01表数量 | 文档：017后完整安装47表，本轮最小演示31表 | 当前DDL逐表去重/演示information_schema |

## 2. Diff与实现边界

| 分类 | 关键文件 | 原因 |
| --- | --- | --- |
| 前端 | web/app.js、product.js、experience.js、app.css、embed.go | 复用原页面、身份、请求与样式；不增加框架/工作台后端 |
| 原查询最小扩展 | ticket/list.go、mysqlstore/list.go、httpapi/collaboration.go；automation/records.go、mysqlstore/automation_records.go、httpapi/notifications.go | 在分页前按正确业务范围筛选，名称取历史冻结集合，保留25项/1000页和当前组织主管权限 |
| 默认演示 | configs/automation.example.json、scripts/m6_project.py | 只用于新演示的接手通知；新捕获使用独立随机server ID避免与既有演示16006冲突；旧marker兼容，不覆盖原配置 |
| CDC | syncpipe/capture.go、cmd/ticketpulse-sync/main.go、migrate.go | 初始化前实际UUID校验与永久错配退出；迁移调用方不能使用空Config |
| 测试/复现 | final_polish_*集成、list_test.go、experience.test.js、final_polish_suite.py；原字面量/浏览器预期 | 真组件边界/跨页/旧配置/角色默认/通知版本；双实例仅测试资源，不成为产品中间件 |
| 文档 | 本报告、RCA、freeze、api/design、source-map、study-manual、data-model、runbook | 更新事实、入口、限制和封存方案 |

没有新增MySQL表或索引、Kafka任务Topic、Redis业务幂等、复杂看板、统计口径、GTID/主从切换或新组件。评论、转派循环、单Action、当前权限、expected_version、完整规则冻结、原子回执、2000候选预算和历史DEFER均保留。

本轮增量Diff以[原始工作区快照](../../evidence/index.md#final-polish)为基准，不以HEAD计算本轮变更。[polish.diff](../../evidence/index.md#final-polish)和[文件变更清单](../../evidence/index.md#final-polish)包含未跟踪的M6文件增量，HEAD至全部工作区Diff另存用于最终完整提交准备。

## 3. 三角色真实Chrome验收

[RUNTIME] 随机库ticketpulse_test_m6_a1b8984f84902226、独立Topic/ES索引/CK空间、独立Redis namespace和固定二进制哈希。API18103与既有18106分开；物理组件复用已归属M6实例，所以不是独占性能环境。密码只在私有login.json，未进入交付包。所有截图来自真实运行页面。

| 流程 | 真实结果 |
| --- | --- |
| 提单/人工认领 | 创建账号工单v1；工程师默认页直接看到可操作任务，团队待认领取未分配；认领v2，站内通知不加版本，开始v3 |
| 真版本冲突 | 第二标签评论到v4；原v3解决请求409。旧成功提示清掉、解决说明保留；显式刷新后原说明提交到v5，创建人明确看到关闭/重开指引并关闭v6 |
| 配置通知完整执行 | 主管配置进入待确认通知与实时预览；网络工单创建/自动分配v2，工程师开始v3、解决v4，创建人收到通知；重开v5、再解决v6、再通知并关闭v7 |
| 搜索上下文 | 关键词支持、id升序、10项、第2页真实游标；进入详情返回后URL完全相同。损坏游标被拒绝，用户点重新搜索后保留原条件并去旧游标 |
| 历史记录 | 原提醒名称在配置修改后仍展示两条原版本3执行；按原名、精确工单号、applied筛选，展开得到原冻结规则及技术身份 |
| 有限循环 | 保留正式comment动作；用户评论v7、Auto评论v8，重复规则被拒绝，无v9效果；skipped筛选与中文停止说明正确，原码/路径仍可展开 |
| CAS与异步保护 | 双标签修改其他规则；旧保存409。读取最新外围列表立即更新，草稿/base不丢；受控网络下读取-取消-恢复后旧返回不覆盖新编辑器；明确应用/保存才提交，其他规则停用状态保留 |
| 保存/删除反馈 | 保存中输入、头/底取消和Esc锁定；完成回列表。删除冲突后关闭对话框，错误在列表可见，显式刷新后再确认删除 |
| 会话/权限 | 实际使本轮主管会话过期，返回地址和草稿保留；初始过期访问/tickets/100后登录仍到原详情，未被主管默认页覆盖。普通用户访问管理/记录有明确权限说明；其他组织隔离由真实HTTP/MySQL回归验证 |

受控网络只用于在途UI验收，已恢复；它不是性能实验。过期草稿案例实际由会话检查主动发现到期，未宣称复现所有在途401组合。纯源码还按会话/路由/原form实例保护异步失败；独立评审复核通过。

前后截图、对应DOM及逐步骤时间在[screenshots](screenshots.md)与[runtime/ui-steps.json](../../evidence/index.md#final-polish)。控制跨度包含工具与DOM采集，不是API延迟；没有把语义点击计为物理鼠标次数。部分初轮截图在首个polish构建采集，受影响编辑器、统计、记录与故障路径在最终构建重新核验。

## 4. 后端门禁与原始证据

| 范围 | 最终结果 | 原始入口 |
| --- | --- | --- |
| 默认/受管/重启/Bootstrap/迁移源 | 5顶层PASS，含真实A/B与CLI子案例，无FAIL | [cdc.json](../../evidence/index.md#final-polish) |
| 受影响后端回归 | 23顶层PASS，无FAIL；版本/权限/原子通知/冻结/回执/因果/Kafka接续/重放/Gold兼容 | [regression.json](../../evidence/index.md#final-polish) |
| 当前产品包race | PASS，实际产品包范围，未误扫历史Go快照 | [final-race.log](../../evidence/index.md#final-polish) |
| vet / module | PASS，全部产品包vet/公开依赖验证 | [final-vet.log](../../evidence/index.md#final-polish)、[module-verify.log](../../evidence/index.md#final-polish) |
| 前端纯语义 | 3 PASS：合法/损坏内部返回、字面模板、样本超限不改合同；JS语法通过 | experience.test.js；最终静态摘要 |
| 独立复核 | code/security/typescript/performance复核及修复后报告保留；无未解决HIGH/CRITICAL | checks/*review-final.md；综合CR见本包 |

[RUNTIME] 终点MySQL两工单为v8/v7，共15个History；CK事实/状态各15物理行、规范版本8/7，ES最新8/7。4通知、7回执（6成功/1循环拒绝）、隔离0，Auto三分区位点追平。本轮没有逐消息导出Kafka全部业务正文，不能仅凭总记录数称“Kafka恰15业务消息”；该Topic总量还含旧快照/周期水位。正文重放与位点合同由真实回归证明。

[RUNTIME] 初始编译、迁移调用方和名称查询失败、修正后的定向与最终全回归全部保留；不把首次失败写成首次全绿。CDC详见[完整RCA](cdc-source-identity-rca.md)。未运行历史十万级压测或重开任何DEFER。

## 5. 保留的限制

- [UNKNOWN] 一次源UUID启动预检不等于检查后的任意DNS/代理/端点变化fencing；没有GTID切主或跨主机HA。
- [CODE/UNKNOWN] 记录过滤先于LIMIT，25项/1000页和10秒请求边界保留；无匹配时仍可能扫描长历史，没有新索引或性能收益承诺。
- [CODE] Auto仍要求输入版本等于当前版本；人工操作先推进时通知也可能stale_input未执行。默认通知避免额外版本竞争，不承诺每次操作都有必达通知。
- [CODE] 1%低授权普通分页的2000候选限制、ES最终一致性、无跨页PIT、无精确原始总数保留。
- [UNKNOWN] 跨主机部署、Redis failover/严格公平、全套Linux/Docker、完整移动端/无障碍矩阵和长期轮询负载未验收。
- [CODE] 账户生命周期、外部通知、附件/SLA、多Action、旧配置/历史回收不进入本轮；不为商业产品完整性扩需求。

## 6. 源码、冻结与本地版本方案

[CODE/RUNTIME] 更新后的[source-manifest.json](../../evidence/source-manifest-v1.0.0-final.json)与[final-source.tar.gz](../../evidence/index.md#final-polish)封存完整公开工作区，包含原未提交M6实现。旧373项基线、历史实验和原报告不覆盖；[完整性记录](../../evidence/index.md#final-polish)记录非本轮文件哈希、资产stat、DDL数量、分支/HEAD和运行收尾。

建议由用户最终执行：先按最终manifest检查暂存范围，不包含artifacts/.local/bin/node_modules/凭据；把全部未提交M6及本轮修复作为一次完整本地提交，消息可用“feat: freeze TicketPulse M1–M6 with verified final polish”，再创建带说明的本地v1.0.0-final标签。不得只git commit -am遗漏未跟踪M6，也不得只归档HEAD。完整可审查命令方案在本包commit-plan.md，**本轮没有执行提交或标签**。

[RUNTIME] 本轮五个业务进程与单独B实例按marker/PID停止，数据/证据保留；共享M6组件及既有18106演示保留，不宣称整机全部端口关闭。之后只做源码/原理学习、故障复盘及面试准备，不开展新的产品调查、架构演进或性能治理。

# CDC实际源身份校验：RCA、最小修复与双实例证据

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
