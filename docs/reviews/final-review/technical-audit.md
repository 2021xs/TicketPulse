## 7. 后端技术深度逐项审计

> **历史审计的公开副本（2026-12-06，Final Polish 之前）。** 下文的373项清单、未提交状态、UX01–UX08及SRC01结论保留审计当时事实；当前382项正式版本已封存为 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)。后续修复及真实验收见 [Final Polish](../final-polish/Final-Polish-Delivery.md)。公开副本只脱敏和修复链接，未删除负面实验、UNKNOWN或架构限制。历史源码行号保留在文字中；源码链接定位封存文件，行号可能因后续修复变化。原始日志、运行数据、源码压缩包及大规模实验资产均 [留在本地](../../evidence/index.md#final-review)，不作为公开下载承诺。

本节每项都给出业务、问题、调用链、原理、难点、证据、替代、缺口、递进追问和可讲性。底层原理按当前代码中的实际机制解释，不将“使用某组件”当作候选人已经掌握其全部实现。历史RUNTIME均来自注册表所列原文件，本轮没有重跑大规模负载。

### 7.1 Go并发与工程实践

1. **业务背景。** 在线用户需要及时返回，ES、CK、Auto则独立推进异步工作，单个异常分区不应堵住全部消费。进程退出要保留未完成输入。
2. **工程问题。** 控制并发所有权、取消、超时、资源占用与重试；不是单纯“开goroutine提升性能”。
3. **源码与链路（CODE）。** [HTTP准入](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/httpapi/api.go)创建10秒请求Context；[Queue.Consume](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/queue.go)每个已拉取分区一个goroutine，分区内串行，WaitGroup结束后处理失败；[Auto.Process](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/auto_consumer.go)以slot限制事务在途，Redis在slot之前。[Store.Open](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/store.go)池20/10。
4. **底层原理。** goroutine是独立执行单元，channel满/SQL连接获取/网络等待都是可能阻塞的边界；Context只对遵守取消的操作有效。WaitGroup负责批次退出，缓冲失败channel容量按分区数覆盖“一分区最多一失败”。锁保护Auto集合缓存和重试计时状态，atomic保护安装状态与计数。
5. **难点。** 分区并发、Auto事务并发、Redis活动连接数和MySQL池是不同概念。默认3分区可有3个回调，但Auto默认2个事务slot；不能因此说物理IO最多2个。多个进程各自池20，也不能说整个数据库最多20连接。
6. **证据（RUNTIME）。** 本轮产品包race通过；历史有取消、Redis申请超时、在途竞争和实际进程重启。race只检测运行路径的数据竞争，不证明业务线性化或无死锁；MySQL并发测试需要独立证据。
7. **替代。** 单worker串行最容易解释和恢复，但慢分区会拖所有任务；每条消息无限goroutine则失去有序进度及可控资源。当前“分区并行、分区内串行”是有业务依据的折中。
8. **缺口。** 等待45秒批次会延后下一次Poll；个别慢分区可影响同批其他分区的下一轮调度。未验证长时公平、多主机调度和goroutine规模上限。退出用短Background Context写心跳是进程收尾，不是把用户请求工作剥离取消。
9. **五层追问。** ①哪层创建goroutine，数量由什么决定？→指向EachPartition。②为什么不能同分区消息并行提交？→不能越过失败前缀。③取消时WaitGroup为什么能结束？→逐个检查数据库/网络Context和失败channel容量。④slot=2是否保护MySQL所有IO？→配置/回执快读和Redis在slot外，多进程池独立。⑤race全绿但重复效果仍可能发生吗？→会，race不检测数据库事务跨进程竞争，必须靠唯一键/原子回执。
10. **评价（INFER）。** 工程实践可靠，适合作为所有主线的底座；单独写“熟悉Go并发”深度有限。最有价值的是解释资源边界和跨分区进度，而非介绍GMP名词。

### 7.2 MySQL事务、锁、索引与幂等

1. **业务背景。** 两人可能同时认领或更新工单，用户可能因超时重复提交创建。负责人失效/转派后权限必须及时改变，历史不能与状态脱节。
2. **工程问题。** 将业务效果、版本和不可变历史原子提交；同时区分“重复创建返回结果”和“旧版本动作冲突”。
3. **源码（CODE）。** [Create](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/create.go)→维护闸门/用户/Auto目录→创建请求唯一INSERT→路由→Ticket/History→完成意图→COMMIT；重复键走replay核对内容摘要。[updateAction](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/actions.go)→当前身份/目录→Ticket FOR UPDATE→领域状态转换→版本条件UPDATE→History。[业务闸门](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/projection/gate.go)用共享/排他锁线性化冻结。
4. **底层原理。** RC事务内唯一键竞争会等待胜者，之后读到已提交结果；写操作当前读使用行锁，版本条件避免陈旧意图覆盖。请求只读快照采用RR，同一请求中的身份、工单、历史和summary一致。InnoDB外键/唯一键/CHECK补充应用校验，不能代替状态机。
5. **难点。** 锁顺序影响配置发布/冻结与业务写的竞争。创建编号由意图行自增产生，允许间隙。COMMIT返回错误不等于数据库没有提交；创建/动作分别返回结果不明，Auto则能重读稳定回执。不能把网络重试直接改成无条件UPDATE。
6. **证据。** 真实浏览器v1–v9/v11与History一致；认领后v2/v3竞争409后刷新恢复。历史`TestM601UserAndAutoConcurrentVersionFence`覆盖两种提交顺序，`ReceiptCollisionRollsBackStagedEffect`覆盖已暂写效果后的完整回滚；不是只测串行重复。
7. **替代。** 仅CAS UPDATE可减少显式锁，但涉及当前人员/团队、关联评论/History仍需事务；只依赖Redis幂等锁不能把MySQL效果一起提交。创建与动作采用统一“都返回原结果”也可设计，但会改变现有合同，本轮不实施。
8. **缺口。** 行锁争用、配置目录排他锁等待与全局维护闸门在高并发下的长期成本未验收。动作没有创建式结果回放合同；这是明确取舍，不能包装成所有操作exactly-once API。
9. **五层追问。** ①为什么Ticket和History同事务？→否则状态与事实可分离。②唯一键在哪、为什么还需要payload_hash？→同键不同意图必须冲突。③为什么RC而不是RR？→重复INSERT竞争后读胜者、写时当前校验。④事务成功但HTTP断了怎么判断？→创建意图或最新状态；动作不返回原结果。⑤去掉行锁/唯一回执、保留CAS能覆盖什么？→可保护版本，但不能独立证明副作用与回执原子，逐条推演评论/通知竞争。
10. **评价。** 业务关联强、实现及故障证据完整，核心主线之一；必须能在白板写出锁顺序和提交不明恢复。

### 7.3 Binlog CDC与Checkpoint

1. **业务背景。** 用户提交MySQL后，搜索、分析和Auto都需要观察同一已提交业务版本，应用双写消息会产生崩溃空窗。
2. **工程问题。** 从已提交事务捕获Ticket与同版History，把所有事件可靠交给Kafka，再推进源检查点。
3. **源码（CODE）。** [Capture.Run](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/capture.go)→Bootstrap/VerifySource→go-mysql StartSync→RowsEvent收集→XID/COMMIT→committed闭包→Queue.Publish→SaveCheckpoint。[decodeHistory](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/capture.go)恢复状态快照和因果。这里复用成熟go-mysql协议解析库，自研的是应用事务组装与恢复适配，不是从零实现复制协议。
4. **底层原理。** ROW事件与事务提交标记不同：读到行变化尚不能对外宣布已提交。FULL行镜像与列元数据支持从行值组装文档，校验checksum。Checkpoint保存源UUID、file/position与bootstrap完成状态，和库内读取进度/SDK重连缓存是不同概念。
5. **难点。** 一笔事务有多事件，前几条发布成功后崩溃会重复；必须整笔确认后推进，不能逐条越过未确认事件。控制表自身也写Binlog，需周期推进无关事务的安全位置，避免递归每个Checkpoint再写Checkpoint。源UUID、配置、保留日志、Topic身份都要兼容。
6. **证据。** M4-02原始矩阵中两节点死亡时发布确认约12.438秒失败、Checkpoint前后位置不变、期间HTTP201；部分事务2业务事件出现4物理记录而规范事实完整。原始文件E01。M6产品最终源码兼容此机制，本轮20个History已投影，但没有重做Broker故障。
7. **替代。** 同事务Outbox使业务事件更直接，也多一个表/业务DML/发布轮询；成熟CDC连接器可减少兼容、快照和解析维护，但仍需业务事件与幂等投影。没有做等负载对比，不声称自研更快或更省资源。
8. **缺口。** 捕获单实例、基于文件位置而非主从自动切换协议；MySQL故障域仍单点。默认未管理路径的Check为空，实际TCP源UUID预检未执行；状态DSN与CDC_ADDR错配防护不足，详见综合报告11.1（SRC01/P1条件风险，运行后果UNKNOWN）。DDL变化、任意超大事务、日志清理后的无缝恢复没有通用保障。超过10000待处理Ticket预算会停止；它不等于全系统任意事务字节有严格上界。
9. **五层追问。** ①为什么必须等XID？→隔离未提交/回滚。②先发布还是先存Checkpoint？→先确认消息，允许重复避免丢失。③事务发布一半崩溃会怎样？→整笔重放，下游业务键幂等。④检查点表写Binlog会不会无限自触发？→只发布业务/水位，控制事务周期推进安全位置。⑤主库切换或日志过期如何继续？→当前拒绝兼容性变化；完整自动恢复能力UNKNOWN，不编造GTID/HA支持。
10. **评价。** 原理与故障边界深、可讲性高；风险是说成“自研生产级CDC”。应强调适配层、依赖、单实例与日志保留。

### 7.4 Kafka投递、消费、Offset与背压

1. **业务背景。** 搜索、分析和自动化消费同一业务事件，各自的失败不应推进其他组的位置，也不能越过本分区未完成消息。
2. **工程问题。** 确认投递、分区有序进度、重放、组重平衡、暂时失败退避与积压边界。
3. **源码（CODE）。** [NewQueue](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/queue.go)配置acks=all、默认幂等、有限请求/记录重试、1000条/8MiB缓冲；[publish](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/queue.go)用回调加缓冲channel与12秒Context等待；[Consume](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/queue.go)分区串行、批次16、批次45秒、提交8秒，暂错回退到失败Offset并暂停该分区。ES/CK/Auto使用独立组。
4. **底层原理。** acks=all依赖ISR/minISR，不意味着所有副本/所有磁盘/所有故障域。生产者幂等PID/sequence解决生产会话内部分重复，不能跨MySQL与Kafka构成事务。提交值表示下一条Offset；跨分区只有向量，不能把位置求和当连续水位。
5. **难点。** SDK为保持幂等顺序可能延后不确定请求的最终回调。当前代码把“等待截止”和“实际最终结果”分开，返回未确认而不是断言未写入；迟到回调不会堵住无人接收的channel。BlockRebalanceOnPoll要求有界批次，无法无限等待外部系统。
6. **证据。** M4-02修正前同步等待超过25秒的失败日志保留；修正后两节点故障不越过Checkpoint、恢复后规范事实一致。三Broker实验RF3/minISR2在同机完成进程故障恢复，默认演示仍RF1。Auto历史崩溃后原/新Offset重放无重复效果。
7. **替代。** 每批连续前缀提交减少RPC但扩大重放窗口；历史原型已经验证并DEFER。单组扇出可少控制状态，但一个投影失败会阻塞全部，且需要内部独立进度。小团队Outbox worker可替代Kafka，但需重新定义保留与恢复。
8. **缺口。** 分区暂停只能限制获取/尝试，不能限制持续写入的源日志磁盘。默认retention=-1不是无限容量。共享Auto组可扩实例，但Ticket热点、全局Quota热点、MySQL和CDC单点仍在。跨故障域/网络分区没有证明。
9. **五层追问。** ①Offset何时提交？→效果/持久隔离后。②为什么分区内不能先提交后完成的消息？→会越过失败前缀。③acks=all在RF1里有什么价值？→只能确认单ISR，不能宣称副本容灾。④Producer确认丢失和Consumer重平衡怎么防重复？→会话幂等不足，依赖业务版本/回执。⑤批提交能省90%RPC为什么没采用？→重放窗口与端到端稳态收益不足，必须看全链路指标。
10. **评价。** 与CDC组成较强可靠传播主线；Kafka事务、消费者组协调器全实现不能由本项目使用情况推导“都掌握”。

### 7.5 Elasticsearch版本、当前权限与分页

1. **业务背景。** 工单转派/权限撤销后，异步搜索可能仍有旧团队旧字段；搜索又要支持关键词、多筛选和深页。
2. **工程问题。** 防旧消息覆盖、防旧投影越权、分页身份绑定与候选预算，同时保持业务字段来自当前权威。
3. **源码（CODE）。** [Elasticsearch.Put](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/search/elasticsearch.go)用strict external version；[Service.Query](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/search/service.go)先Freshness再RR授权快照→ES候选→MySQL批量授权→版本相等→返回summary；[candidateBatch](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/search/service.go)100首批、低通过率后最多400；[BeginSearch/Authorized](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/search.go)使用当前用户/团队。
4. **底层原理。** strict external仅接受更大版本；相同版本冲突安全当作duplicate_or_old，但不独立检测同版本不同内容，依赖源唯一业务版本及对账。search_after需要稳定排序加唯一打破平局；AES-GCM游标绑定用户/组织/查询/目标/到期，防篡改和跨身份复用。没有PIT时跨页更新可能重复/遗漏。
5. **难点。** ES可预过滤当前组织/团队来减候选，但授权最终仍用MySQL。低密度候选需扫描到page_size+1来确定下一页，2000预算耗尽必须失败，不能返回伪完整页。长RR快照跨ES往返会占连接；M5先读Freshness解决“一次搜索占连接再等同池连接”的风险。
6. **证据。** 本轮转派后旧工程师403、搜索新工单命中；M5-04真实ES暂停时MySQLv4/ESv3，旧团队搜索空/详情403，恢复后新团队见v4。完整AB18组ID/顺序/预算页一致；1%page20两版都不完整。原始E09/E10，当前普通UI页证据另列。
7. **替代。** MySQL小规模全文/条件查询少一个投影；PIT可固定搜索快照但不能固定当前授权变化；缩短RR或跨请求缓存需重新审查授权一致性。把ES权限直接当权威不可接受。
8. **缺口。** 普通提单人的团队/负责人候选只来自成员关系，虽然可见自己跨团队工单，也无法用相应团队候选筛选。1%普通页20的完整遍历BLOCKED；跨页一致快照、精确总数不是当前承诺。外部版本不等于立即可搜索，refresh仍约1秒默认。
9. **五层追问。** ①为什么仍回查MySQL？→异步权限与字段可旧。②同版本409为什么安全、什么时候不安全？→唯一源版本；内容冲突需独立检查。③为什么不返回ES total？→计数可能泄漏权限且与当前过滤不一致。④search_after加密游标是否保证跨页无遗漏？→不保证更新中的全局快照。⑤1%授权怎么保证page20？→当前预算不能保证；优化减少往返不消灭密度成本，不把候选不足伪装成功。
10. **评价。** 权限与版本联合审计很适合面试，深度比普通“接入ES”高。低选择性失败必须主动说明。

### 7.6 ClickHouse事实、聚合与去重

1. **业务背景。** 主管看新增、首次解决效率和当前积压；转派不能把旧团队业绩改写，重开/再次解决不能多算首次解决。
2. **工程问题。** 至少一次消息、乱序与回填下的正确指标，以及百万级历史聚合的计算/内存成本。
3. **源码（CODE）。** [AnalysisProjection](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/analytics_consumer.go)验证同版History与Document→事件事实/状态；[ClickHouse.Canonical](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/analytics/clickhouse.go)分别argMinIf/argMax，arrayJoin生成指标，uniqExact检测同业务键内容冲突；[DDL](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/clickhouse.sql)两张普通MergeTree，ORDER BY组织/工单/版本。
4. **底层原理。** MergeTree排序键用于物理裁剪/聚合顺序，不提供业务唯一约束。物理重复可保留；首次按最小动作版本，当前按最大(version,complete)，NULL放tuple中避免独立argMax跳过空值。日期和团队过滤在first/latest之后，防窗口内再次解决替代窗口外首次事件。冲突不因日期不命中而隐藏。
5. **难点。** 两表插入非事务，第一表成功第二表失败需重放；必须区分事实/状态终点。完整精确冲突检查较贵，不能以简化指标替代合同。CTE并不天然只执行一次，原计划3次事件+2次状态读取，最终两次物理扫描。
6. **证据。** 本轮历史窗口10新增、6首次解决、平均16h50m与人工Gold一致；两张新工单规范版本20。历史计划org1全窗口读取5,090,265→2,057,396行、内存350,611,151→60,599,752字节（约334.4→57.8MiB）。最终20并发120秒2942/2942成功，24.373QPS，P99 1025.969ms；最终50并发预热50/50错误而安全停止，不能说50并发已稳态通过。
7. **替代。** MySQL统计少投影；ReplacingMergeTree/物化视图可能降低查询成本，但不能仅等待merge处理所有重放、首次、同键冲突和迟到修正。持久预聚合需建立更多写入与恢复状态，本轮没有必要重新引入。
8. **缺口。** 每请求仍扫描本组织大量历史/状态并做精确冲突检查；最新SQL不是无限规模方案。没有日期分区、持久预聚合或自动历史回收合同。4GiB内存跟踪上限不是OS RSS硬限；多并发共享内存会失败。
9. **五层追问。** ①为什么不能count物理行？→重放会重复。②首次解决怎么排除重开后的第二次解决？→argMinIf业务版本。③为什么日期筛选不能提前？→会丢原首次。④argMax多列独立聚合有什么NULL风险？→字段来自不同版本；整tuple选择。⑤为什么单查询334→58MiB仍50并发失败？→并发查询、exactdistinct、缓冲、服务预算与峰值相加，不能从均值外推容量。
10. **评价。** 技术与业务联系强、原始计划/失败证据好，可作为SQL/性能主线。面试需能画出首次/当前两个时间维度。

### 7.7 Snapshot + Tail、Watermark与投影重建

1. **业务背景。** 搜索/分析投影损坏或要建立新目标时，需要回填现有工单和历史，期间源可能继续变化。
2. **工程问题。** 固定输入、保留增量重叠、独立进度、失败后续跑、确认边界和全量内容对账。
3. **源码（CODE）。** [Rebuilder.freeze](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/rebuild_snapshot.go)先Kafka分区起点，再源位置/RR快照，将条目写入sync_rebuild_items；[tailClient/barrier/catchup](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/rebuild_tail.go)使用任务自身next_offset，源MySQL提交barrier，再等每分区同标记；[Reconcile](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/reconcile.go)对当前、历史、指标与目标身份核对。
4. **底层原理。** 先取Tail起点再取快照形成重叠而非空窗；重复通过业务版本去重。RR固定读取视图，但长事务持有Undo且快照条目自身有写放大。Watermark必须来自源提交并传播到所有分区，Lag0不能证明最后MySQL提交已经被CDC读到。哈希是内容核验，不是推进位置。
5. **难点。** 快照必须验证历史版本连续、前后状态连接及最新Ticket一致；仅比行数不够。每条Tail必须等于该分区next_offset，不能借在线组位置覆盖重建任务。日志起点过期、目标UUID变化、快照载荷缺失均要拒绝。
6. **证据。** M5-02原始最终任务completed、attempts2，固定条目1,075,303全部应用；后续源100,212工单/975,735历史，源前后不变、报告consistent且差异0。有真实SIGKILL续跑和独立核对。M5-01旧“十万恢复失败”不能永久当最终状态，也不能把独立内容一致误当当时正式验收成功。
7. **替代。** 维护停机后一次导出/重建失败重跑，少控制表但重复工作/停机变长；直接取日志末端再快照会有不安全空窗；改用成熟CDC快照组件可以减少自维护，但须映射当前History/恢复合同。
8. **缺口。** Snapshot items复制完整载荷，十万输入控制数据曾约3.37GB，明显超过仅业务状态的轻量控制面。百万未执行。长事务Undo、并发回填影响和持续保留增长不是全部已测得；源发生变化时对账不应假装一致。
9. **五层追问。** ①为什么需要Snapshot和Tail两部分？→历史已有数据+新变化。②顺序为什么是起点先于快照？→保重叠无空窗。③为什么所有分区都要看到同barrier？→位置向量，无全局单Offset。④哈希相同还需源前后检查吗？→变化中的时态不能混比较。⑤为什么完整恢复比重新导入慢/大？→快照固化、History链检查、目标身份和进度审计都有实际成本。
10. **评价。** 技术深且有十万/崩溃证据，适合备用展开；定位为可恢复投影维护，不叫分布式任务平台。

### 7.8 A/B投影与受控读切换

1. **业务背景。** 建立候选B并追平后，API搜索与统计需要一起切换；失败时回原A必须重新证明A仍完整。
2. **工程问题。** 同机维护窗口中的可恢复切换意图、目标归属、进程排空、读修订连续和显式反向恢复。
3. **源码（CODE）。** [CommitReadSelection](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/read_switch_commit.go)在当前freeze/证明/排空成立后原子提交选择、修订和操作；[ObserveReadDrain](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/read_api_drain.go)、[ObserveAPIReady](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/read_api_ready.go)读取实际同机boot/PID/hash/监听和业务探针；[WriterLease](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/projection/writer.go)named lock与owner epoch是合作式归属。
4. **底层原理。** 读选择与投影ACTIVE/PREPARED登记不同；A→B→A修订应1→2→3，不能倒退到1。提交前后故障有不同可恢复状态；COMMITTED后不能“取消为没发生”，需保持新事实并显式反向操作。游标绑定目标/修订避免旧游标进入新目标。
5. **难点。** MySQL CAS只能原子化控制状态，不能原子化HTTP迟到请求与ES/CK后台写。后台没有拿epoch检查每个写请求，named lock不等于后端fencing。安全范围依赖操作者独占、枚举全部进程、排空并维护冻结。
6. **证据。** 历史实际1→2→3，ES/CK每分区marker和committed_offset均覆盖，内容对账差异0；故障矩阵含PLANNED/marker/proof/read_commit/API_READY/RESUME前后SIGKILL与显式反向恢复。最终M6又有Auto参与往返的回归。本轮未执行读切换。
7. **替代。** 单目标停机重建更便宜；ES alias只能切ES，不能自然原子切CK/进度/游标身份；人工改配置少持久状态但崩溃后需人工辨别结果。当前复杂机制的学习价值高于小团队业务必要性。
8. **缺口。** 无热切换、自动回滚、跨主机进程fencing、未知远端writer隔离或故障域HA。该能力对外宣称这些场景应BLOCKED。当前readruntime多处依赖macOS工具，完整Linux复现未验收。
9. **五层追问。** ①为什么A/B不能直接改URL？→多读器/位置/游标会混目标。②回A为何revision不能回1？→新事实与游标失效边界。③COMMIT后API启动失败怎么办？→持久阶段恢复或显式反向。④epoch能否挡迟到ES写？→不能，服务端没有请求级校验。⑤保留这么多表还只能同机是否值得？→是学习完整恢复边界，非最经济商业架构；若只需维护停机可删一大块能力。
10. **评价。** 原理深、面试风险最高之一。只能放备用故事，并主动先讲限制；夸成生产无损热切换很容易被追问击穿。

### 7.9 Auto配置冻结、原子回执与终端通知

1. **业务背景。** 规则可能在事件排队期间被编辑或停用；用户/Auto同时修改，通知又不能制造无意义的工单新版本。
2. **工程问题。** 固定事件语义、明确取消规则、保持一个效果与一个稳定结果、跨Offset重放，区分工单修改与终端通知。
3. **源码（CODE）。** [rootCatalog/SaveAutomation](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/automation_config.go)共享锁冻结原集合，配置发布排他锁+expected_revision，semantics=2且旧集合不改；[Select](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/automation/model.go)最高优先级/并列拒绝；[ExecuteAutomation](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/automation_execute.go)当前取消/操作者/Ticket版本/目标检查→效果→唯一回执→COMMIT；[autoNotify](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/notifications.go)通知INSERT同事务，无新History。
4. **底层原理。** 不可变版本保存“当时适用的完整规则集合”；当前取消代次是另一种时间语义。普通编辑只影响新用户根，停用/删除取消旧代次，重新启用不复活旧代次。幂等键为org/ticket/input_version，输入摘要含不可变History；ExecutionID由dataset/业务键/rule派生，Kafka位置不参与。
5. **难点。** 回执最后INSERT唯一冲突时，必须先回滚所有已暂写效果再读胜者。COMMIT错误后回执不存在只能说结果未明，不能强行新效果。用户修改使输入stale时保存终态拒绝；胜出规则失败不改选另一匹配规则。notify当前接收人授权、模板单次展开、同执行唯一，不参与工单CDC反馈。
6. **证据。** 本轮通知保持v6/v8，原/新配置编辑和409保留草稿，删除规则历史仍在。历史SIGKILL提交前无效果/提交后一次效果、8执行者重放、用户竞争两种顺序、旧semantics升级、通知实际SIGKILL和换Offset都有真实测试文件。原始注册表E16起可查各案例。
7. **替代。** 只存“当前命中规则”丢失旧集合优先级/条件可解释性；Redis锁/任务lease会增加与MySQL提交的空窗；Outbox不能单独替代消费端回执。固定同步业务分支可以更简单，但丢配置发布和异步执行语义。
8. **缺口。** 历史集合与回执持续保留，不能随意删后重放旧消息。每组织最多32规则、累计128身份墓碑；UI不显著提示身份寿命预算。配置JSON/回执JSON查询筛选成本和长期版本数量未知；notify只有创建人/当前负责人且每输入一条，不是通用通知平台。
9. **五层追问。** ①规则何时冻结、为何不是消费时？→排队中的语义可重复。②编辑与停用为何不同？→业务调整与撤销旧执行代次。③唯一键为什么不包含Offset？→同事件换位置仍一次效果。④冲突在效果写完之后发生，怎么保证无重复？→整个事务回滚后读胜者。⑤如果扩到外部RPC还能同事务回执吗？→不能，现合同仅同库效果；需要新的副作用协议，不能照搬exactly-once。
10. **评价。** 项目最适合核心讲述的部分；同时能串事务、Kafka、并发、权限和产品副作用边界。

### 7.10 持久因果链、防循环与防延展

1. **业务背景。** 自动转派/评论会写新的业务事件，可能再次触发规则；两规则互相触发或一规则自触发不能无限执行。
2. **工程问题。** 跨进程/重放保留根与父关系，准确区分循环和合法再次用户操作，并限制无环长链。
3. **源码（CODE）。** [Cause.Root/Validate/Next](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/causal/cause.go)维护完整有界path；[Auto.Process](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/auto_consumer.go)验证origin/根/当前/父ExecutionID/同Ticket/准确集合；[insertActionHistoryCause](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/history.go)随History持久，CDC从列恢复。
4. **底层原理。** 路径是单父单输出的因果证据，不是全局DAG。重复Step=(RuleID,TicketID)拒绝；深度默认8、硬16，字节默认2048、硬4096。用户动作开新根，Auto继承旧根和原集合。SHA-256是稳定身份摘要，不是签名；可信来源还依赖MySQL/Kafka边界与校验。
5. **难点。** 不能将缺失/截断的Auto cause重置空根，否则保护被绕过。深度和循环不同：8条不同规则无环仍可能耗资源。完整path避免每层SQL回查，却在History/Binlog/Kafka重复复制字节。当前仅同Ticket，所以以version-path_length复核根成立；扩成跨工单后这个关系不成立。
6. **证据。** 本轮101号用户评论v10→Auto评论v11→cycle_detected回执，不再v12，删除规则后旧名称/路径仍可读。历史有间接环/实际进程重启/新用户根、深度/非法因果/快照隔离和受控四模式算法证据。算法测试不同Ticket节点不重复不代表正式支持跨Ticket合流。
7. **替代。** 一律忽略origin=auto最简单且不会级联，失去两步自动交接；只存depth阻止无限长链却无法尽早识别环；全局visited/root预算表可支持复杂分支，但引入锁/持久状态且超出合同。
8. **缺口。** 没有跨Ticket、多父合流、严格根共享额度或全局公平。1+D上界只针对单根与单分支，持续用户根仍可带来无限总工作量。字节上界校验与默认规则数量可能先于深度限制拒绝，不能保证每条链都能跑满8步。
9. **五层追问。** ①为什么不能只用内存visited？→重启和跨实例丢失。②为什么用户重开不应视为旧环？→新的用户根。③为什么path不是日志装饰？→参与执行拒绝与身份验证。④无环就安全吗？→不，深度/字节/单输出限资源延展。⑤跨Ticket后如何验证版本与根？→当前不能直接延用version减path；需新合同，不宣称现有DAG引擎能力。
10. **评价。** 与原子回执合成第一条简历主线。讲清当前边界更有价值，夸“通用防无限工作流”有风险。

### 7.11 Redis双维度、加权Lua与GCRA

1. **业务背景。** 多个Auto实例共享数据库/投影资源；某组织不能各实例拿独立满额桶，动作成本也可能不同。
2. **工程问题。** 单次共同判断全局与组织尝试额度、原子扣减、统一时间、RetryAfter、故障保守处理。它不处理业务幂等。
3. **源码（CODE）。** [Redis.Allow](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/flowlimit/redis.go)250ms申请Context、连接上限4、命令重试关闭；[token.lua](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/flowlimit/token.lua)Redis TIME、两桶先计算、单MSET写两额度和签名；[gcra.lua](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/flowlimit/gcra.lua)对比预计TAT与now+burst*interval。三个Key同Hash Tag。
4. **底层原理。** 令牌桶补充`min(B,token+elapsed*rate)`，weight扣额度；GCRA以微秒TAT表达债务，`next=max(now,TAT)+weight/rate`，允许条件`next<=now+B/rate`。两维均满足才更新，拒绝RetryAfter取两维需要等待的最大值。Lua运行不交错，但命令报错不会撤销之前的写。
5. **难点。** 两次SET可能第一成功第二错误，因此用一次MSET；之后TTL/响应不明仍可能已扣，不退款。配置签名防同namespace混算法/速率导致绕额度；同槽满足Cluster多Key脚本条件，却把全局配额集中成热点。Redis不可用不fail-open；额度等待在MySQL事务外。
6. **证据。** 两客户端每模式480输入，约5.976秒、10/s/burst4：local126通过、token63、gcra63。MeanCallMicros 411.165/355.500是单短样本，不能证明GCRA更快。真实OOM/非法Key状态/Redis重启证据存在；重启无RDB/AOF恢复新burst，输入Offset保留，恢复一次业务效果。
7. **替代。** 单进程桶适合单实例，但多实例额度约乘实例数；只全局桶省组织Key但没有组织上限；固定并发保护同时在途，不能替代速率。GCRA当前可运行且语义相近，没有证据要求把它变成正式默认。
8. **缺口。** 额度是“尝试”不是精确CPU/SQL预算，失败会浪费额度、成功效果不退款。无跨故障严格速率、Cluster运行验收或组织公平调度。初始突发可能在重启后再次放开；HTTP性能保护未证明。重試30秒内存计时在人工重启后重置，不是永久跨重启retry_count。
9. **五层追问。** ①为什么两个维度必须一起判断？→先扣global再拒org会浪费且错状态。②Lua出错会回滚吗？→不会，先计算单MSET缩小部分写风险。③为什么使用Redis TIME？→多客户端统一时钟，但服务器时间变化仍需理解。④同槽设计能无限扩Cluster吗？→不能，全局Key热点集中。⑤GCRA值更少/单次更快为何不默认？→没有重复等负载工程收益，默认稳定且两者故障边界相同；不能为简历换算法。
10. **评价。** 底层机制扎实，适合备用故事。若写成“保护正常用户性能提升X%”或“严格公平分布式限流”会被证据击穿。

### 7.12 性能定位、实验设计与失败复盘

1. **业务背景。** 十万数据恢复对账超时、主管看板并发内存失败、低授权搜索多批往返、消息积压首见变慢，都是不同端点和分布的问题。
2. **工程问题。** 分离瓶颈层、等价负载、吞吐分母、成功/失败、资源与实验扰动；局部指标改善不代表全局改善。
3. **源码（CODE）。** [Diagnostics/Query](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/search/service.go)分段计时、候选/授权/连接持有；[reconcileHistoryPage](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/syncpipe/reconcile.go)OR形式keyset查询；[Canonical](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/analytics/clickhouse.go)单次事实/状态扫描；scripts/m504_bench.py、m503_bench.py与历史观察器保存逐请求/资源/SQL证据。
4. **底层原理。** 复合索引范围条件要和词典序排序匹配，tuple写法和优化器计划可能不同；相同索引下减少扫描/排序才能归因SQL。连接复用影响临时端口与TIME_WAIT；更多并发可能只增加排队。CTE重复展开、exactdistinct和聚合缓冲会放大内存。
5. **难点。** closed-loop完成QPS与固定到达率是不同负载；统计请求的P99不能与核心列表QPS混合。MySQLprepared Execute不能只统计Query/digest，观察线程快照不能漏闲置连接。跨进程墙钟回拨需单调锚点，不得相加各阶段P95当端到端P95。
6. **证据。** M5-02同索引三轮中间页中位308.188→24.905ms，500行内容哈希一致，首批优势小/有反向样本。M5-04 1%/page20/c50成功QPS111.410→155.685，P99全请求483.485→343.535ms，422同时6511→9331；100%/c200为2836.109→2567.895QPS、P99 183.605→204.957ms，不能宣称普遍提速。CK20/50边界见7.6。M6小样本只能讲额度/成本，不能作保护收益。
7. **替代。** 先提高资源/超时容易掩盖语义/计划问题；减少正确性检查可能更快但不等价。使用成熟监控能省插桩，但要能定位业务版本、Offset和首次可见仍需关联标识。当前实验原始文件保留比一个总分更可复核。
8. **缺口。** 绝大多数是本机、短窗、有限重复、软资源预算；共享背景活动与预装载存在。没有生产SLO、独占故障域、小时级混合耐久、百万级运行和跨平台容量证明。不同M5阶段不能直接复用为带M6默认配置的最终系统容量。
9. **五层追问。** ①QPS分母包括排空吗？→按各实验原定义。②422更多为什么还叫改善？→单成功处理效率改善，但完整分页未解决。③增加池40为何不一定更快？→可能把排队转移到服务端，必须看瓶颈。④CDC排空快80%为什么不采用？→下游积压/端到端尾延迟恶化。⑤如何排除缓存、背景活动、测量遗漏和时钟偏差？→看输入/AB次序/计划/原始日志/负样本；不能排除的标UNKNOWN。
10. **评价。** 最值得强调的不是峰值数字，而是从真实失败到等价修复，以及知道何时不采用优化。可作为第三条简历主线。

### 7.13 部署、测试、诊断与恢复能力

1. **业务背景。** 本地组件很多，演示/故障实验不能覆盖他人数据；恢复不能因为文件缺失就重建成新身份，版本升级也不能让旧API继续写缺因果事件。
2. **工程问题。** 资源归属、显式迁移、安装冻结、二进制一致、启动/停止、身份兼容、证据留存和失败后人工接手。
3. **源码（CODE）。** [m6_project.py](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/scripts/m6_project.py)验证marker/runtime/随机schema/API边界与二进制哈希；m6_environment.py核对源UUID/组件data；[InstallAutomation](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/automation_config.go)、[InstallNotifications](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/internal/mysqlstore/notifications.go)保持维护冻结；[supervise](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/cmd/ticketpulse-sync/main.go)区别重试与身份/日志失效终止。
4. **底层原理。** “资源名字相同”不等于同一数据集，需UUID/TopicID/索引/表身份；PID可复用，需命令与哈希/启动身份共同判断。DDL可部分成功，安装来源/结构检测防静默降级；业务闸门不能fence任意SQL客户端，因此必须替换所有合作写入进程。
5. **难点。** no-reinitialize与幂等安装的边界、重复恢复操作、旧进程识别、缺组件data拒绝、暂错有界预算和错误后的人工步骤。成功日志不等于内容完整，要核对数据库/回执/位点/投影。
6. **证据。** 本轮新库31表、固定二进制5进程，18106未接管，专属进程全部退出且数据保留。历史缺失元数据/源日志拒绝、实际API/CDC/Auto重启、A/B阶段SIGKILL、Redis实际重启都有原文件。纯算法race与integration故障证据分开。
7. **替代。** 只提供单进程+MySQL演示少依赖、容易交付；完整Compose可以统一管理，但不会自动解决日志身份与恢复协议。现在Compose只含MySQL，原生macOS脚本是实际验收路线；不能把构建成功当任意平台部署成功。
8. **缺口。** 没有通用账号管理、备份恢复演练、完整Linux/Docker/空缓存下载矩阵、自动目标退休/历史清理及生产安全运营。测试门禁多但没有统一覆盖率证明；旧资产进入Go包搜索导致`./...`失效，是可复现性成本。
9. **五层追问。** ①如何证明没连生产/旧演示？→marker/随机资源/UUID/端口/二进制。②文件没了为什么不自动重建？→会改变身份并丢恢复依据。③DDL失败后重跑安全吗？→看部分结构与来源合同，不猜测。④FEATURE_COMPLETE为何还不能商业交付？→功能范围完成与平台/运营/安全准备不同。⑤删一半控制状态能否简化？→先列每状态崩溃窗口；接受失败全重跑/人工停机可删，但不能保留原能力口号。
10. **评价。** 有严格本地实验工程价值，平台能力有限。面试适合作为证明主线可信的证据组织方式，不建议独立夸“完善DevOps平台”。
