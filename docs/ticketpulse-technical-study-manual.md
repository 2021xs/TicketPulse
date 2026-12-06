# TicketPulse 项目全量技术学习手册

这份手册用于从业务调用链掌握 TicketPulse，而不是背诵组件清单。项目最终范围为 M1–M6：工单、身份、搜索、指标、投影恢复、有限自动化配置、站内通知与共享限流。每个章节以源码、持久化边界和实际异常证据回答“为什么存在、哪里最难、怎样验证”。最后一次产品补全见第十七章和最终产品交付。

源码基线为 b881aaf04b5d3964a6054ed6dac2e00055718e60，M6最终工作区在 feat/m6-final-automation，未提交未推送。行号以本轮工作区为准，后续缺陷修复应重新定位。CODE是代码事实，RUNTIME是实际运行，INFER是解释，UNKNOWN是没有足够验证。实验详情与口径集中在 [最终交付](m6-final-delivery.md)，不把历史峰值当当前容量。

## 阅读顺序与关键判断

1. [CODE] 先理解一张工单的生命周期，再读MySQL事务；状态、版本与History是贯穿整个系统的业务键。
2. [CODE] 事件产生于已提交Binlog，Kafka保证可靠传播；Checkpoint和Consumer Offset分别证明不同边界。
3. [CODE] ES是候选投影，MySQL仍复核当前权限与版本；CK是追加事实，统计必须先按业务键规范化。
4. [CODE] Snapshot+Tail允许重叠，因此恢复依赖版本幂等、独立位置与对账，不依赖“消息只出现一次”。
5. [CODE] Auto效果与最终回执原子，Kafka负责等待；工单因果写History，终端通知保留输入因果与回执。普通context不能替代这些持久化证据。
6. [CODE] Redis只约束资源尝试，不代表业务执行成功；额度与COMMIT不组成分布式事务。
7. [RUNTIME/INFER] 最有价值的学习证据是失败前后的合同：提交不明、回放、错误状态、SQL漏计、Lua错误不回滚、队头阻塞与资源水位。
8. [UNKNOWN] 单机验证没有证明跨主机高可用、严格限流故障上界或长期公平性。项目不再为这些问题扩展功能。

| 名词 | 这里的含义 |
| --- | --- |
| 业务版本 | 每个合法工单效果增加1，是History、ES、CK和Auto输入的稳定键 |
| 创建幂等 | 相同用户请求ID和内容摘要重读原创建结果，动作重试另用expected_version |
| Checkpoint | CDC已可靠发布的MySQL Binlog位置，不是下游完成位置 |
| Offset | 某消费者组/某分区下一条消息的位置，不能把不同分区相加为连续水位 |
| Watermark | 源库提交的标记在各分区传播，用于证明边界被消费 |
| 因果根 | 独立用户操作产生的新事件身份；自动化继承同一根 |
| 执行回执 | 已匹配输入的最终处理结果，与业务效果同事务 |
| TAT | GCRA的理论到达时间，把已用额度转换为虚拟时间积压 |
| 功能冻结 | M6结束后只修正确性、部署和文档，不新增中间件/模块 |

## 一、业务模型：为什么工单需要版本和历史

[CODE] TicketPulse把创建、认领、开始处理、解决、重开、关闭和转派分成明确动作。普通用户只能查看自己创建的工单；Agent按当前有效团队访问并按负责人权限处理；主管/管理员可在本组织执行管理动作。人员、角色、组织和团队关系由服务器数据库读取。

工单有pending、in_progress、awaiting_confirmation、closed四状态。解决写解决说明并首次写first_resolved_at；再次解决不覆盖首次时间。用户只能从待确认重开或关闭，已关闭不能直接重开。重开保留有效负责人；负责人失效但团队有效则清空负责人、回待处理，History写reopened_requeued；团队失效需主管带原因管理重开到有效团队。

[CODE] 评论同样提升版本和更新时间，因为它是一个真实业务效果，需要被投影与历史追踪。评论正文不加入ES全文索引。当前Ticket保存最新状态，History保存每版前后快照及事件团队；指标和审计不能拿当前团队反推历史团队。

~~~go
func HTTPAction(req Request) Response {
    identity := ServerCredential(req) // 不接受客户端角色
    input := ParseExpectedVersion(req)
    return TicketService.Action(identity.UserID, input)
}
func ActionTx(userID, input) {
    begin READ COMMITTED
    acquire OPEN write gate FOR SHARE
    read current user FOR SHARE
    read frozen Auto catalog revision FOR SHARE // M6安装后
    ticket := SELECT ... FOR UPDATE
    validate current permissions / team / owner / input.version
    after := DomainTransition(ticket, input)
    UPDATE tickets ... WHERE version=input.version
    INSERT comment if needed
    INSERT History(before, after, root cause)
    commit
}
~~~

| 源码入口 | 需要理解的事 |
| --- | --- |
| internal/ticket/service.go：Routing、CreateRequest.Validate、Create | 参数合同、内容摘要、有限路由候选 |
| internal/ticket/actions.go：Claim、Start | 当前负责人、状态和expected_version |
| internal/ticket/lifecycle.go：Resolve/Reopen/Close | 首次解决、有效负责人恢复、终态约束 |
| internal/ticket/collaboration.go：Transfer/ManagementReopen/ManualClose | 管理权限与带原因恢复 |
| internal/mysqlstore/actions.go：updateAction | 锁、领域动作、版本、评论、History同事务 |
| internal/mysqlstore/detail.go：Detail | 授权和展示数据共用请求内RR只读快照 |
| internal/mysqlstore/list.go：List | 当前MySQL权限与稳定排序 |

[RUNTIME] 原业务集成覆盖并发认领、旧版本重试、账号/团队失效、事务失败回滚和创建幂等。2026-12-03技术冻结的M6浏览器工单从v1经两自动效果到v3，再处理/解决/重开/再次解决/关闭到v8；History8条，评论1条，旧版本409。测试中的“从closed重开”曾返回409，修的是测试，原业务合同没有扩展。

三级追问：

| 层级 | 问题 | 回答依据 |
| --- | --- | --- |
| 1 | 为什么不用最后写入者覆盖？ | expected_version表达用户读到的状态，FOR UPDATE串行化竞态，版本冲突显式返回 |
| 2 | 数据库唯一键能否解决全部动作幂等？ | 创建请求键保证意图唯一，动作旧版本重试故意冲突；不同业务合同不能统一成原结果返回 |
| 3 | 用户写入和Auto同时修改时怎样证明不覆盖？ | 同一工单行锁+条件版本UPDATE；Auto输入版本严格相等，否则stale_input回执；并发集成和History连续性 |

## 二、MySQL创建幂等：提交结果未知如何恢复

[CODE] 创建请求以creator_id/request_id唯一、payload_hash核验。先预留ticket_create_requests获取自增身份，再选择有效团队，插Ticket、History，补预留ticket_id，最后提交。重复键事务在READ COMMITTED下等待胜者后读已提交结果；相同键不同内容返回幂等冲突。

~~~go
begin RC
reserve UNIQUE(creator, requestID, payloadHash)
if duplicate:
    old := read reservation
    require same payloadHash and committed ticketID
    return read ticket
insert ticket
insert creation History
finalize reservation ticketID
commit
// COMMIT结果不明：客户端仍使用原requestID和原内容重试
~~~

[INFER] 事务原子保证不会出现“有幂等成功记录但没工单”，提交不明仍需要协议恢复。幂等不是不重试：它让重复请求在业务层回到同一个结果。Auto回执借鉴这一原则，但它按不可变业务事件而非HTTP请求键。

锁顺序为闸门→当前用户→Auto目录→工单或创建预留/团队；配置编辑也先用户再目录。Auto执行目录后再读取操作者共享锁。没有在持有事务时申请Redis或下游RPC，避免放大连接占用。

| 证据 | 位置 |
| --- | --- |
| 创建预留与重复键读取 | internal/mysqlstore/create.go：Create、replay |
| 同事务History | internal/mysqlstore/history.go：insertActionHistoryCause |
| 合成请求的并发/提交不明测试 | internal/mysqlstore/integration_test.go |
| Auto对应边界 | internal/mysqlstore/automation_execute.go、automation_process_integration_test.go |

三级追问：为什么唯一键必须在事务内；RC为何让等待后的重复键读取看到胜者；COMMIT错误时为何不能直接改键重发。正确回答需要明确意图键、隔离级别和网络结果不确定三个不同问题。

## 三、身份与Web：持久会话和当前权限

[CODE] bcrypt验证密码，随机32字节会话秘密仅保存SHA-256；Cookie HttpOnly、SameSite=Strict，默认8h固定到期，HTTPS设置Secure。Cookie写校验Origin和X-CSRF-Token，登录也校验同源。Authorization存在时不回退Cookie，客户端身份字段不授权。

[CODE] 每次会话读取关联当前有效账号；退出撤销持久记录。权限不能缓存到永不过期JWT中代替当前团队关系。详情/列表RR快照只保证单次请求内一致，不保证连续请求跨页同一个静态全集。

~~~go
Login(username,password):
    normalizedAccount := lookup
    bcrypt.CompareHashAndPassword
    random := crypto/rand
    INSERT session(sha256(random), user, absoluteExpiry)
    return HttpOnlyCookie(random), CSRF(random)
CookieWrite:
    require Origin == actual scheme+host
    require exactly one Cookie and CSRF matches secret
    read current active user
    call normal business transaction
~~~

[RUNTIME] M1回归验证Cookie/CSRF、轮换、到期、停用和重启。M6配置API另外验证缺CSRF403、主管成功、requester读写403、客户端操作者400、修订冲突409、另一组织配置不变。浏览器测试起初在已有登录状态跳转login而找不到表单，修正为测试显式清理会话，不把它归为产品登录故障。

源码地图：internal/ticket/session.go（请求、token/CSRF派生）、internal/mysqlstore/session.go（Login/Session/Logout）、internal/httpapi/session.go（cookieIdentity、sameOrigin）、web/app.js（界面请求和会话恢复）。

三级追问：CSRF与身份认证各防什么；为什么只保存随机token摘要而密码用bcrypt；退出之后在途已提交事务是否可撤销。第三层需要区分新请求凭证撤销和已执行业务事务，不承诺回滚已提交效果。

## 四、CDC：已提交业务与日志之间的恢复合同

[CODE] HTTP只写MySQL。go-mysql读取ROW/FULL Binlog，按事务收集Ticket与同版本History，在XID/COMMIT之后发布。事务内多个相关表行组成一条业务事件；评论提升Ticket版本使其也有投影事件。控制表行在解析中跳过，但仍占Binlog与CPU。

[CODE] 每条消息Kafka确认后才保存Checkpoint；同事务部分发布成功、后续失败，Checkpoint留原位置，重启允许重复发布整个事务。Producer幂等减少同会话内部重试重复，不能保证应用重启重读Binlog不会重复业务消息。

~~~go
pendingTickets := map[TicketVersion]Document{}
pendingHistory := map[TicketVersion]History{}
for event := range binlog:
    RowsEvent: collect relevant after rows
    XID:
        for version in deterministicOrder:
            Kafka.Publish(ticket, history, commitPosition) // acks=all
        SaveCheckpoint(commitPosition) // all publications confirmed
        Heartbeat()
        clear transaction buffers
~~~

[CODE] Capture持有MySQL专用named lock，只有一个源捕获者；连接断开退出，外部runner从持久Checkpoint重启。源UUID核对真实TCP复制端点与状态库。无关提交位置周期保存，避免Checkpoint自己的Binlog无限自激更新。水位由源MySQL落库提交，再每分区发布；它是控制消息，不是工单效果。

| 函数/文件 | 阅读问题 |
| --- | --- |
| internal/syncpipe/capture.go：Run、committed闭包、decodeHistory | 何时才能发布，History如何关联版本/因果 |
| internal/syncpipe/store.go：Lock、Checkpoint、SaveCheckpoint、Heartbeat | 锁连接和控制SQL的成本 |
| internal/syncpipe/snapshot.go：Bootstrap、CurrentPosition | 起点先存后快照，重叠允许重复 |
| internal/syncpipe/kafka_identity.go：VerifyQueue、VerifyExistingQueue | Topic重建和身份丢失如何拒绝 |
| internal/syncpipe/watermark.go：IssueWatermark、ApplyWatermark | 水位提交和分区向量 |

[RUNTIME] M2/M4历史故障验证事务部分发布与Checkpoint不前移。M6实际API/CDC/Auto重启保留History因果，并换Offset重放无新效果。最终实验发现“效果已完成+当前Lag0”时末尾CDC可能尚未发布，验收改为先观察最终CK事实，再判断位点。这个经验对应消息尚不存在和消息已被消费两个不同状态。

三级追问：

| 层级 | 问题 | 必要证据 |
| --- | --- | --- |
| 1 | 为什么HTTP不直接同步Kafka？ | MySQL权威事务与CDC解耦，避免业务COMMIT和发布双写窗口 |
| 2 | 为什么KafkaProducer幂等还需要业务幂等？ | Producer会话序列只覆盖运输重试，Binlog重放可用新会话/新Offset |
| 3 | 发布部分成功、Checkpoint写失败、进程重启各发生什么？ | 原事务重放、重复允许、下游external version/规范键/Auto回执；故障时间线和源位置 |

## 五、Kafka消费：位点、安全重放和分区隔离

[CODE] 既有业务Topic三分区、工单ID为Key；不同组ES/CK/Auto独立。acks=all、有限Producer重试，默认RF1/minISR1；M4-02另在同机三Broker实验验证RF3/minISR2。关闭Auto Commit；每分区顺序，持久下游或隔离之后同步提交下一Offset。

~~~go
poll up to 16 records
for each fetched partition concurrently:
    for each record in partition order:
        result := process(record)
        if transient: stop this partition at failed record
        if terminal durable: CommitRecords(record)
rewind+pause only transient failed partitions
allow rebalance after bounded batch
~~~

[CODE] BlockRebalanceOnPoll与45s批次期限保护处理期间归属，失败重读未完成输入。不能提交一条失败前的后续记录来跨过空洞。不同Partition的Offset是向量，不是可相加的连续全局序号。保留范围过期或Topic ID改变时拒绝恢复。

[INFER] 分区隔离不是任意任务并发平台。一个慢事务仍可占据同分区，批次等候可有有界影响；M6不支持慢外部RPC，事务2s、额度即刻判定，分区暂停期间不会持有业务锁。全局资源耗尽时每个需要额度的输入都会延迟，不能通过更多goroutine修复共享资源不足。

[RUNTIME] 原测试观察一个分区阻塞而其他分区提交、两成员rebalance无丢失。M6Redis故障对应输入Offset留在原位置，恢复一次效果；实际Auto重启后原Offset重读以及新Offset重投均幂等。物理消息保留无限时间/容量仅是演示配置，磁盘仍需门禁；不承诺永远可重放。

代码位置：queue.go：NewQueue/Publish/Group/ConsumerClient/Consume/Progress/ReadRecord；linkerrors/分类；consumer.go与analytics_consumer.go；auto_consumer.go使用相同队列逻辑。

三级追问：At-Least-Once为何是正确合同；rebalance时已提交效果未提交Offset如何接续；为什么Kafka事务不能把MySQL业务COMMIT变成Exactly-Once。第三层需要说明跨系统效果原子与位点原子不是同一事务，当前靠持久业务键和重放收敛。

## 六、ES搜索：当前授权与最终一致投影

[CODE] ES以Ticket ID为文档ID、业务版本作strict external version。已写版本不被旧版本覆盖，相同版本视为重复/旧投影。搜索只读ID/version候选，MySQL在请求内RR快照批量复核当前组织、创建者/成员团队、版本和最终字段，不返回未经授权ES计数或正文。

~~~go
Search(request,user):
    freshness := read control status before authorization transaction
    access := BeginSearch(user) // one RR read-only connection
    decrypt cursor bound to user/query/target
    loop within candidate budget:
        candidates := ES.Candidates(current scope, after, bounded size)
        authoritative := access.Authorized(candidate IDs)
        keep candidates where MySQL.version == ES.version
        stop after page_size+1 or proven end
    if budget exhausted without proof: fail, not partial success
    return MySQL summaries, encrypted next cursor
~~~

[CODE] 游标AES-GCM绑定用户/组织/查询/投影身份，1h；没有PIT或跨页MySQL快照。原A游标在切B后409；B回A修订递增，旧A游标也不复活。日期/权限按当前请求读，投影滞后可能暂时漏结果但不能泄露旧团队工单。

[CODE/RUNTIME] M5已修复搜索持有事务再取池连接导致循环等待，将新鲜度移到授权事务之前。HTTP Transport有界连接复用防止临时端口耗尽；低授权选择性下候选批次按命中率100→最多400，仍最多2000候选和最终授权。M6只复用，不重开发优化。

实际失败经验：[M5-04原报告](m5-04-delivery.md)记录了默认ES连接复用不足时可复现的本机临时端口耗尽；原始错误计数、负载和修复前后结果应按该报告及其证据读取，不能当作M6当前容量。M6的新索引失败来自隔离ES的磁盘分配水位，调整本轮设置后8项定向回归通过。这两组证据分别说明连接复用和磁盘分配问题。

| 位置 | 关键函数 |
| --- | --- |
| internal/httpapi/search.go | searchTickets：请求预算和安全诊断 |
| internal/search/service.go | Query、candidateBatch、encode/decodeCursor |
| internal/mysqlstore/search.go | BeginSearch、Authorized、SearchFreshness |
| internal/search/elasticsearch.go | Put、BuildQuery、Candidates、连接复用 |

三级追问：ES过滤为何不够授权；为什么版本严格相等会漏结果却保安全；持有RR连接等ES是否有代价、为何不能把新鲜度查回事务内部。需结合M5池等待和M6全链路无WaitCount，不外推“不会有池等待”。

## 七、ClickHouse：历史事实、首次事件和最新状态

[CODE] CK两张普通MergeTree：ticket_events、ticket_states，排序组织/工单/版本。追加允许重复，正确性不依赖后台merge。事实业务键组织/工单/版本；状态取最大(version,complete)。先写Fact，再写Current，两次成功后保存处置并提交Kafka；中途失败允许重写两表。

[CODE] 统计先按版本得到首次创建、首次解决、当前最新状态，再按Asia/Shanghai左闭右开窗口与历史事件团队过滤。当前积压来自最大版本且不受日期限制。重复物理行不多计，冲突的同版本业务内容触发错误，不悄悄取任意一行。

~~~go
Consumer(event):
    fact,current := validate immutable History matches Document
    INSERT ticket_events if fact exists
    INSERT ticket_states
    persist Delivery terminal
    commit partition Offset
Metrics:
    by ticket: argMinIf(created/resolved version), argMax(current version)
    detect same key different business content
    emit daily/team/overview using frozen business semantics
~~~

[RUNTIME] 十工单Gold为人工预期JSON，固定窗口新增10、首次解决6、平均60600秒，积压5；不允许正式SQL生成预期。M6浏览器保留Gold10/6/60600，额外实时工单只影响当前积压。最终全链三组CK物理事实/状态12或36，与History版本数一致；重放专门测试中物理重复允许。

[CODE/RUNTIME] M5-03将重复物理扫描收敛为两表各一次按工单归并，并利用现有ORDER BY/有界聚合设置降低内存。十万固定资源历史长测验证20并发，不把该能力加到本轮小样本或其他环境容量。没有增加物化视图/持久预聚合。

关键源码：analytics_consumer.go：AnalysisProjection/CKConsumer.Run；internal/analytics/clickhouse.go：Canonical/Metrics；service.go：Query；tests/analytics/prd_gold.json；reconcile.go：完整规范事实比较。

三级追问：为什么普通MergeTree可幂等；如何避免“首次解决”被迟到旧消息或再次解决改掉；Fact成功Current失败再读时为何没有分布式事务仍可收敛。需要区分逻辑规范化与物理去重，解释累计成本及conflicting内容处理。

## 八、Snapshot+Tail与完整对账

[CODE] M4创建独立重建任务、独立ES/CK目标、固定输入快照与每分区NextOffset。Kafka起始EndOffsets先于RR业务快照，保证Tail覆盖重叠；冻结的是重建输入，不等于长时间停止业务写入。任务可暂停/重启，源快照哈希和目标UUID校验防止读错空间。

~~~go
CreateRebuild(): save immutable options and separate targets
FreezeInput():
    startOffsets := Kafka.EndOffsets
    sourcePosition := MySQL.Position
    begin RR
    scan complete immutable History and current rows
    persist bounded rebuild input and content hash
    commit
Run(): replay snapshot into separate targets
Tail(): read independent offsets, idempotent projection, save next per partition
Barrier(): source marker through real CDC, await every partition
Reconcile(): exact keys, versions, content and metric contract
~~~

[CODE] Reconcile在MySQL一致快照读取全部期望，与ES外部版本和CK规范事实比较。job completed或Kafka lag0不代替差异0。源历史缺失、目标UUID变更、日志保留缺口、冲突内容都会拒绝验证。M5-02把历史游标元组OR改成可用现有索引的等价展开，保持业务全集和RR合同。

[RUNTIME] 真实SIGKILL后的任务恢复、前置投影成功后游标失败、Kafka重叠、过期拒绝和目标损坏已回归。十万正式恢复历史证据最后差异0，但M6没有再跑十万，仅复用当时证据。保留目录可能包含历史不完整源码副本，所以Makefile扫描live packages。

源码地图：rebuild.go：Create/Run；rebuild_snapshot.go：freeze/verifySnapshot；rebuild_tail.go：catchup/Follow/barrier；rebuild_target.go：身份与目标；reconcile.go：Reconcile/分页/字段对账；009任务表/010索引。

三级追问：快照起点为何要在业务读取之前；不同分区怎样证明同一边界，不能用Offset总和；如何区分完整内容证明和任务进度，为什么重建不能重用实时组Offset。第三层要给重叠/遗漏反例和持久输入恢复证据。

## 九、A/B切换：维护窗口内可证明的恢复

[CODE] 011建立业务闸门和不可变目标合同；012建立候选交接和WriterLease；013–015建立持久读选择、受控进程排空和回滚。A为ACTIVE、B为PREPARED，读选择切换不改这两个原登记。revision单调递增。

[CODE] 切换过程重新业务冻结，在排他闸门锁确认旧已准入写事务结束；新源标记传播到各目标，逐分区Kafka提交位置、两套内容和当前writer身份验证；受控旧API真实退出后提交读选择，启动新API，真实Search/Analytics/权限/标记就绪再恢复写入。冻结不会自动过期，崩溃仍需exact freeze_id。

~~~go
freeze business gate
begin immutable switch intent with revision CAS
verify target identity, fresh source marker and every partition
verify full projection content
enumerate direct controlled processes and stop/drain old APIs
commit read selection revision
start new API with expected target
probe real data/permissions/status
resume exact freeze after fresh proof
~~~

[INFER] WriterLease协同保护合作进程，MySQL named lock与epoch能拒绝后续调用，但无法取消已经到达ES/CK的请求。因此没有下游请求级fencing，也不支持未知远端writer自动接管。单机macOS枚举/直接无重启launcher与维护窗口是项目明确边界，不包装成生产热切换。

[RUNTIME] 原A→B→A最终回归通过；M6启用Auto的独立往返在B处理根、切A后相同根不重复，新根照常两效果，两投影差异0，回执4条。Auto不是ES/CK投影writer，不随读选择变化换组；维护冻结会保留未完成输入，快照历史不触发它。

关键位置：projection/gate.go；handoff_control.go与target_consumer.go；read_switch_control.go；read_api_drain.go/read_api_ready.go；readruntime/process.go；013–015DDL。完整操作只维护在demo-runbook与M6-runbook。

三级追问：持久freeze与普通开关有何区别；为何发现PID退出还需二进制摘要/父进程/重启配置；epoch为何不能提供ES请求级fencing。最后一层需要明确已在途请求、单机信任与外部状态验证。

## 十、M6可靠ECA：小范围如何保留完整正确性

[CODE] 规则集合为不可变RuleSet，单事件最多一胜者。Trigger包括created/assignee_changed/commented及已有状态变化；Condition为History字段合取；Action为assign/comment/notify。新semantics=2、旧semantics=1保持原解释。相同最高优先级拒绝，不改选随机规则。每组最多32，不为数千规则引入索引/Redis缓存。

[CODE] 用户事务冻结集合修订，包含所有规则，避免只校验缓存命中而漏新规则；子事件同修订。集合缓存按版本读，不需要复杂失效协议。当前目录仍从MySQL读取用于取消与数据集校验，配置不存在或错误不能解释成无规则。

~~~go
set := LoadExact(org, cause.revision)
selection := set.Select(history) // deterministic, immutable
if selection.none: finish without receipt write
if existing := ReadFinal(org,ticket,inputVersion): verify same History hash; finish
quota before transaction when actual attempt needed
execute transaction:
    recheck current catalog cancellation
    recheck current operator/tenant/ticket version/target
    apply <=1 effect:
        ticket change: update version and History cause
        notification: insert notification, no new ticket version or History
    insert FINAL UNIQUE(org,ticket,inputVersion)
    commit
~~~

[CODE] 输入摘要对原History业务与因果内容编码；换Offset或transport ID不会改变它。回执唯一键只按事件，使最高规则集合的整个终态不会被重放重新匹配。规则执行和副作用幂等在有限单Action同库事务中合一，无需三个重复控制表。消息幂等、业务幂等、防循环、限流仍是不同责任：它们分别减少运输重复、保护效果唯一、保护同根执行扩张、保护速率。

[CODE] COMMIT结果未知时只读取持久回执，可能已提交但当前context过期则后续Kafka重读；不能把超时当没执行。最终唯一INSERT冲突显式Rollback后读胜者。当前版本不等输入版本保存stale_input，不用自动化覆盖用户后续操作。部分多Action根本不在合同内。

[RUNTIME] 两执行者在快速读均未发现回执后释放屏障，最终一次效果；8客户端已完成重放均正常。before_receipt异常回滚，提交响应丢失恢复、实际SIGKILL、Offset前中断、非法目标、配置普通编辑/禁用/权限/CSRF都已验证。规则集合编辑后旧输入使用原目标3，新版本目标11不影响旧执行。最终补验还确认用户/Auto同时在途的两种提交顺序，以及已暂写效果后回执唯一键冲突的完整回滚，入口在 automation_concurrency_integration_test.go。

| 源码 | 入口与职责 |
| --- | --- |
| automation/model.go：87/138 | Validate、Select，排序/合取/动作合同 |
| mysqlstore/automation_config.go：SaveAutomation | 目录CAS、不可变集合、取消墓碑 |
| mysqlstore/automation_execute.go：41 | 原子短事务、终态、回执冲突 |
| syncpipe/auto_consumer.go：132 | 校验→版本匹配→回执→配额→事务 |
| httpapi/automation.go | 主管配置读写，同Cookie/CSRF |
| cmd/ticketpulse-auto | migrate/configure/show/receipt/status/isolation/replay/run |

三级追问：

| 层级 | 问题 | 正确回答/证据 |
| --- | --- | --- |
| 1 | 为什么Kafka已有队列不再加MySQL任务表？ | 当前动作短、同库、单效果；Kafka未完成Offset可等待与重放，回执只存最终结果 |
| 2 | 若COMMIT成功而Offset没提交，执行标识用什么？ | dataset+org+ticket+input_version，final unique receipt和History同事务；不是Offset |
| 3 | 规则编辑/禁用、用户并发、消息换Offset同时出现怎样决定？ | 原集合绑定，取消代次当前检查，版本严格相等，旧回执不改；需要逐条用测试时间线说明 |

## 十一、持久因果链：context失效之外保存什么

[CODE] 普通Go context只在当前调用中传值/取消，不能自然穿过MySQL/Binlog/Kafka。M6把Cause同业务History写入，CDC解析HistoryJSON，现有Kafka正文保留它，Auto重新校验并在内存检查路径。未增加MQ、因果表或路径查询。

Cause包含格式、来源、根/当前/父执行、原集合修订、完整RuleID+TicketID路径。父执行是前一工单修改效果身份，根是原用户操作。工单事件链只有单工单，每个History效果提升一个版本，因此能用v−pathLen恢复根版本并校验root/current/parent哈希。通知是终端效果，不写新的History路径，不能把通知成功当新工单事件。不同工单正式输入拒绝；纯算法的不同Ticket节点仍验证不误判。

~~~go
Next(parent, rule, ticket, execution, D):
    validate parent JSON identity/size/path
    if pair(rule,ticket) in parent.path: return cycle_detected
    if len(parent.path) >= D: return depth_exceeded
    next := copy(parent) // 不原地改父输入
    next.parent = parent.execution
    next.execution = stable current execution
    next.path = copy(parent.path) + pair
    validate next size
    return next
~~~

[CODE] 重试没有新路径写入；回执已完成就读原终态。用户独立操作总新根，即使触发相同Rule+Ticket也合法；同分支重复节点保守拒绝。来源auto但载荷丢失、nil路径、非法ID、错误parent、超长度都隔离，不从空路径继续。

[INFER] 满路径复制成本O(D)、检测O(D)，D≤16；空间来自几个64字符ID和短pair列表，不值得为了几十字节新增逐层数据库查。深度与payload界限相互独立；单输出1使根放大≤1+D。严格全根预算只在分支业务真实存在时有价值，本项目不加入分支业务。

[RUNTIME] 合成四模式none/cycle/depth/combined，外部最多12效果；循环三例分别1/2/3停止，独立不重复链仅cycle会走到第一次重复而depth4早停。真实分配3→11→3链v4终止；用户新根v5继续两效果后v7再停。实际重启与Kafka新Offset保留原完整因果。不会声称精确识别所有自然收敛逻辑。

三级追问：静态DAG为何不足；Rule ID单独去重如何误挡跨工单；经过数据库CDC、重放/清理历史后怎么恢复。第三层答案：消息自带完整路径，但规则版本/回执/数据集身份仍须保留；清理后不再保证旧事件业务幂等，不把缺原因果重置根。

## 十二、Redis限流：原子申请、虚拟时间和故障保证

[CODE] 正式默认Redis令牌桶；GCRA和本地桶用于理解算法/对照，不把三套同时放入一个正式请求。global/org两维、weight由Action配置。所有实例相同namespace/算法/速率/突发值，否则共享config签名拒绝，不能意外产生多个独立额度。

令牌桶保存可用token与补充时间；GCRA保存TAT。算法为额度等价的两种表达，Redis TIME统一时间，不依赖多机器壁钟。每次Lua先计算所有维度，任一不足返回最大RetryAfter而不扣；通过后一个MSET写两状态与config，再TTL回收。

~~~go
Token: tokens=min(B, tokens+max(0,now-last)*R)
       allow iff tokens>=W; tokens-=W
GCRA: interval=1/R
      next=max(now,TAT)+W*interval
      allow iff next <= now+B*interval
TwoDimensions: require all allow, then commit all state
~~~

[CODE] 加权W>B永久不能满足，保存明确跳过结果；W代表配置额度，不是测量后的资源等价。TTL至少恢复到满容量所需时间再加1秒；过期新桶不应早于额度自然恢复。RedisCluster要求同Hash Slot，{namespace}使所有global/org/config共同路由，代价是全局热点。

[CODE/RUNTIME] Lua原子执行只有“执行期间无其他命令插入”，报错不自动回滚前面的写。曾有先写一个维度后另一个报错的设计风险，最终先完整校验再MSET；坏配置、损坏状态、OOM下两状态都不扣。noeviction比随机逐key淘汰适合双额度状态：eviction可能早于自然恢复重置额度，生产更应隔离专用Redis资源。

[CODE] SDK用go-redis/v9，最多4活动连接、250ms申请deadline、无自动命令重试。结果未知可能已扣额度，不退款；接着重试可以再扣但业务唯一不受影响。配额在业务事务前，local slots有界，事务2秒，Kafka分区退避/取消、累计预算30秒，耗尽停止不Ack。无无限goroutine/内存任务队列。

[RUNTIME] 双客户端480次约6秒，本地126、Redis两算法各63，证明共享额度；加权2、热点组织拒绝不部分扣全局，其他组织可用余量。实际Redis断开期间业务v1/无回执/输入Lag保留，重启后v2一次；无持久Redis重启重置burst，不能声称故障下严格全局限流。全链12根两效果组24最终效果，Redis75尝试51暂拒，Auto完成P95约2.47s。

[INFER] Redis扣减与MySQLCOMMIT不必两阶段提交。额度是尝试资源而非完成业务计数，失败浪费额度可接受；退款协议会带来更复杂的重复/不确定状态。独立应用连接池隔离连接配额，但不隔离MySQLCPU/IO/行锁。多额度限制成本不等于严格公平调度。

| 源码 | 需要掌握 |
| --- | --- |
| flowlimit/limit.go | 本地桶、两维互斥、Wait预算/取消 |
| flowlimit/token.lua、gcra.lua | Redis TIME、最大RetryAfter、MSET与TTL |
| flowlimit/redis.go | SDK边界、Keys/签名、Allow结果分类 |
| auto_consumer.go、queue.go | 事务前申请、本地在途、分区暂停与Poll期限 |
| redis_integration_test.go、resource_integration_test.go | 两客户端网络计数、OOM/配置故障 |

三级追问：令牌桶与GCRA的burst/权重数学关系；两个key怎样保证无部分扣减、Cluster为何同槽；主从切换丢TAT、客户端超时、Redis重启时还能给什么保证。最后一层正确答案是单实例Lua保证和故障限流保证必须分开，业务幂等仍由MySQL事务。

## 十三、成本与实验：如何证明而不夸大

[CODE/INFER] 每个Auto实际效果增加一次MySQL业务事务，ticket/History/receipt3条DML，评论再1条；路径存原History无需额外SQL。原用户根事务增加一次目录共享读；每条候选输入读取当前目录，成功路径两个回执快读及事务再目录校验。无命中无回执写，但不是零SQL。

本章原成本实验只使用assign/comment，每个工单修改效果再次走CDC+Kafka+ES/CK+Auto。用λ原用户根速率、E平均额外工单修改效果，则业务事件λ(1+E)，本合同E≤D。重复投递、通知和no-op不产生新工单版本；通知与被拒回执仍增加Binlog字节，但不产生工单业务事件。SQL、Binlog原始Rows事件、Kafka业务消息、CK物理行必须各自计数。本轮没有为notify重做性能实验，旧样本不能作为通知成本结果。

[RUNTIME] 最新成本样本来自20261203T121422.509104Z，每组12根。业务效果0/24/24；业务事件12/36/36；ES36或12、CK36或12。完整SQL复核469/1422/1584，含观察读；Binlog98,178/332,340/333,334字节，含控制表和事务开销。PoolWaitCount全部0，所以没有足够证据宣称限流保护业务延迟。

失败的观察设计同样有学习价值。MySQLdigest没有prepared Execute计数，不能把DML0当真实成本；初始活跃thread清单漏闲置/提前新建连接，最终按该随机schema全部Connect范围复核。general log短时开在隔离实例，三组都有测量开销；SQL原始bind可能含二进制摘要，只输出去值后的语句形态和计数。

[CODE/RUNTIME] 全链实验固定规模、单次有效样本；修复测试失败后补跑而不追加负载。真实服务lag、SQL、Binlog、Search首见、CK最终事实、Redis调用和因果记录全部保存。Search轮询是首见上界；Redis网络统计含连接/PING/脚本缓存，不等于Lua每个GET的网络RPC。

原M5容量证据只能在原环境解释：十万正式恢复和查询优化已验证；百万未执行；M4同机Broker故障不证明跨故障域；历史DEFER性能原型未正式运行。把不同实验吞吐相加是错误推断。

三级追问：为什么SQL少不等于整体更快；怎样区分1个用户根、2个额外效果和消息重复；如何设实验停止条件与独立正确性对账。回答应给固定12根/三组/单次窗口、手工Gold和原始位点，不只展示吞吐最高值。

## 十四、可观察性与排障路径

一次用户操作用Root串起History与Auto回执；rule版本和matches说明当时选了什么，reason说明stale/cycle/depth/cancel/目标无效等终态。无匹配不写回执可由原History+不可变集合纯函数重算；缓存缺失或配置故障则留输入，不能解释成没规则。

~~~go
Diagnose(org,ticket,inputVersion):
    read authoritative History cause and immutable revision
    read final receipt
    if receipt exists: inspect state/reason/outputVersion
    else: recompute deterministic selection
          inspect current Kafka partition offset and Auto process
          inspect Redis availability/quota, write gate, target permissions
    if malformed: inspect isolation by topicID/partition/offset
~~~

[CODE] 本机CLI给show/receipt/status/isolation/replay，日志仅有限身份/状态，不记录原Cookie/密码/正文。隔离保存原消息，CLI只给大小/摘要；重放保留正文、新Offset+审计。发布成功审计失败明确不确定，不把日志打印当恢复成功。

[INFER] 诊断的技术价值来自可恢复证据和终态解释，不是“加日志”。KafkaLag0不能替代业务/CDC完成，回执applied不能证明ES/CK完成，Redisallowed不能证明COMMIT。每一步应使用对应权威证明。

三级追问：未触发如何证明无匹配；一个root最终有哪些副作用；成功效果但无Offset确认与非法隔离怎样分别恢复。答案需原History、冻结set、回执、分区位置和恢复记录联合，而不是只看TraceID。

## 十五、源码地图与学习安排

本表是从业务到故障的阅读路线，本轮准确函数行号在 [源码地图](final-source-map.md)，取舍依据在 [技术决策](final-decisions.md)，后续修复可用rg重新定位。

| 顺序 | 文件 | 建议断点/阅读入口 |
| --- | --- | --- |
| 1 | internal/httpapi/api.go | user/create/ticketAction，身份和错误合同 |
| 2 | internal/ticket/service.go、actions.go、lifecycle.go、collaboration.go | 请求校验与纯状态变化 |
| 3 | internal/mysqlstore/create.go、actions.go、history.go | 事务、版本、History与幂等 |
| 4 | internal/httpapi/session.go、mysqlstore/session.go | Cookie/CSRF/持久会话 |
| 5 | internal/syncpipe/capture.go、snapshot.go、store.go | ROW事务→消息→Checkpoint |
| 6 | internal/syncpipe/queue.go | Producer、分区Consume、Offset安全推进 |
| 7 | consumer.go、analytics_consumer.go | 两投影副作用/恢复/隔离 |
| 8 | internal/search/service.go、mysqlstore/search.go、elasticsearch.go | 当前授权、版本、游标、预算 |
| 9 | internal/analytics/clickhouse.go、service.go、db/clickhouse.sql | 事实规范化与指标口径 |
| 10 | rebuild.go、rebuild_snapshot.go、rebuild_tail.go、reconcile.go | 独立恢复、重叠与差异证明 |
| 11 | projection/gate.go、handoff_control.go、read_api_*、readruntime/process.go | 冻结、writer、进程排空与受控切换 |
| 12 | automation/model.go、mysqlstore/automation_config.go、automation_execute.go | 冻结版本与原子效果 |
| 13 | causal/cause.go、syncpipe/auto_consumer.go | 根/父/路径验证和保守拒绝 |
| 14 | flowlimit/limit.go、redis.go、token.lua、gcra.lua | 双额度数学、原子、等待故障 |
| 15 | automation_*_integration_test.go、m6_suite.py、artifacts/m6-final | 用真实断点重建异常时间线 |

学习时每个模块先写一页“输入、权威状态、提交点、重试身份、失败后留下什么”。再挑一次真实失败，画时间线并读对应数据和日志。最后回答第三层追问。无需寻找新亮点或增加组件。

## 十六、已经实现、实验对照与未确认事实

| 类别 | 范围 | 讲述方法 |
| --- | --- | --- |
| 正式实现 | M1–M4既定行为、已合入M5局部修复、M6有限ECA/因果/Redis默认桶及最终配置/通知 | 以当前代码和回归为依据 |
| 可运行对照 | 本地桶、GCRA、Auto none、有界合成无循环保护 | 说明为何是实验，不同时部署混用 |
| 历史DEFER资产 | CDC/Consumer/Refresh等性能原型 | 原位置保留，不当作正式代码收益 |
| 未实现/未验收 | 任务队列、长外部RPC、DAG、跨工单合流、全根预算、RedisHA/Cluster、公平调度 | 只写学习清单，不进入功能计划 |

[UNKNOWN] 完整Docker/Linux、全部空缓存发行包下载、跨主机故障隔离、长期峰值稳定性、Redis failover速率一致性、历史记录清理后的任意旧事件恢复都未确认。M6配置与回执没有后台清理平台。默认无限Kafka保留不等于无限磁盘，实际部署必须定义恢复保留合同。

项目最终状态与维护边界见 [功能冻结记录](feature-freeze.md)。后续可以重读源码、复盘原证据和练习问答；不自动添加中间件/模块，不重开已结束的性能优化。无法核实的问题保留UNKNOWN，不能填成生产成果。

## 十七、产品配置与通知：成功不等于新版本

[CODE/RUNTIME] 最后一次产品补全把“创建分配”和“解决确认”变成真实用户闭环。主管在页面配置，工程师收到持久通知并打开工单，创建人收到处理完成提醒；循环规则可以在执行页解释并停用。配置和通知是已有执行合同的产品入口，不增加流程引擎或运行状态平台。

理解通知应先从事务分支入手。assign/comment需要修改工单，版本、History和回执一起提交；notify不改变工单，只插入通知和最终回执。它仍锁定当前工单并检查输入版本，因为通知内容和接收人依赖这个版本。回执唯一键没有改变，重放只能读回同一终态，不能因为Offset变化重发通知。

~~~go
input := immutable History and frozen RuleSet
selected := highest priority, reject ties
validate cause and acquire quota/inflight outside transaction
begin READ COMMITTED
    check write gate, current catalog, current manager
    lock current ticket; require ticket.version == input.version
    if notify:
        load current recipient, check current ticket visibility
        render four literal field tokens
        INSERT notification UNIQUE(org,execution)
        receipt.effect_kind = notification
        // no ticket UPDATE, no History, no output_version
    else:
        domain change, UPDATE ticket, INSERT History
        receipt.effect_kind = ticket_update
    INSERT FINAL receipt UNIQUE(org,ticket,input_version)
commit; only then acknowledge Kafka
~~~

[CODE] 回执唯一冲突必须回滚整笔通知事务；通知唯一冲突也不能忽略或伪造成功。提交结果不明时读取持久回执，仍不明就保留Offset。通知保存当前执行身份和输入因果，但不创建新工单事件，所以原事件链中版本与路径长度的关系仍成立。不能为了通知可追踪而写一条虚构History。

[RUNTIME] 实际SIGKILL验证了通知提交前无通知/回执，提交后两者均存在；恢复后始终一条通知、工单v1和一条创建History。八执行者竞争、先写通知后回执冲突、提交响应丢失、真实Kafka换Offset和Redis故障都保存了结构化证据。用户先修改时自动通知以stale_input拒绝；通知先提交时用户仍可沿原版本完成操作，因为通知不提升工单版本。

[CODE/RUNTIME] 冻结集合同时冻结解释器语义。新增字段为空时使用omitempty，旧semantics=1的JSON编码与摘要输入一致，旧集合不改写；新semantics=2才接受通知和状态触发器。真实升级测试先保存旧格式、冻结用户根，再编辑新集合，旧输入仍按原目标执行。条件和文本都不能从当前配置重新解释旧事件。

权限要分别看发送和读取。发送时当前接收人必须有效、同组织且有工单访问权；读取时再用同一快照复核当前身份、团队和工单。通知是旧内容的持久副本，单靠接收人ID只能证明“曾经发给谁”，不能证明“现在还能看什么”。权限失效时接口隐藏工单ID、标题、正文与来源，只保留本人的消息占位和已读操作。

[CODE] 页面冲突处理也属于正确性：表单提交expected_revision并去除服务器身份字段，409保留草稿，读取最新规则后展示内容差异，再明确应用和保存；不自动覆盖。消息查询复用同一会话的在途请求，跨会话不复用结果。页面可见时30秒轮询，通知跳转继续走原详情API。

| 深挖层级 | 问题 | 应说明的事实与证据 |
| --- | --- | --- |
| 1 | 为什么没有通知微服务、WebSocket或外部消息？ | 本轮是单库持久站内通知；一次事务可直接完成效果和回执，页面轮询满足当前闭环 |
| 2 | notify成功为何output_version为空？ | 成功代表通知持久化，不代表工单改变；History/Kafka/CK按工单业务版本计数 |
| 3 | 发送后权限失效怎么办？ | 当前读取快照重验权限并隐藏内容，工单跳转仍授权；真实转队后旧负责人无法借通知取正文 |
| 3 | 旧规则、并发编辑、重复消息和提交不明一起出现？ | 原集合/语义冻结、当前取消代次和版本检查、通知与回执唯一键原子、终态后Offset；逐一对应升级和故障证据 |

源码入口是automation/template.go、mysqlstore/notifications.go、automation_records.go、httpapi/notifications.go和web/product.js；准确定位见源码地图。原始数据与浏览器场景见 [最终产品交付](m6-product-delivery.md)。下一阶段练习用源码和数据讲清这些边界，不增加功能来补充面试故事。

## Final Polish最终学习补充

[CODE/RUNTIME] 最终状态FEATURE_COMPLETE — FINAL_POLISH_VERIFIED。角色工作台、规则预览/历史查询、接手通知、配置冲突/草稿/异步保护及源身份修复见[最终交付](final-polish-delivery.md)，启动边界见[CDC RCA](cdc-source-identity-rca.md)。完整安装017后47张MySQL表；当前最小演示31张，不是每事件访问全部表。

首先沿状态DSN→原CP/内存位置→实际TCP UUID→Bootstrap/SaveCP/Snapshot→StartSync阅读。对比原错误顺序，解释为什么仅去掉Check条件不够；进一步说明两条连接之间仍有TOCTOU，不能夸成动态源fencing。再读migrate-kafka，理解为什么迁移也要完整复制Config和同源预检。

默认演示的负责人变化改notify，不增加版本；自动评论与有限级联仍保留。真实认领v2/通知v2/开始v3证明消除默认无意义竞争；另一标签先评论导致旧版本409仍成立。通知也保留输入版本检查，不能承诺无条件必达。

列表COUNT/分页前状态与未分配过滤、记录原冻结名称/状态/工单号过滤，可与本轮28旧记录25+3分页证据一起读。JSON_TABLE lateral关联的是原修订与胜出RuleID，非当前名称；LIMIT限制返回量而非所有历史扫描成本。

前端学习重点是：合法深链接优先；受控地址解析异常返回null；读取最新只刷新外围而不丢原草稿/base；明确应用后才采用新expected_revision；保存中输入/取消/ESC冻结；异步返回按会话/路由/原form实例拒绝影响新界面。预览样本警告不应收窄服务器模板语义。

本轮没有新增性能收益、生产规模或HA证据，原DEFER和失败实验仍按当时条件学习。学习退出标准仍是能独立画出持久边界并推演失败，不继续开展功能、架构或性能新方向。
