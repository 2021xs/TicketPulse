# TicketPulse 最终数据结构、索引与组件合同

[CODE] 本文按M6最终工作区的DDL与真实调用路径编写。完整结构来源为db/schema.sql、db/migrations/006–017及db/clickhouse.sql；001–005是旧库增量迁移，不向当前新库重复安装。表存在不表示对应功能已初始化或正运行。最终运行步骤见 [M6运行手册](m6-runbook.md)，业务事务见 [设计](design.md)。

## 表的职责与安装范围

[CODE] M1基线9表，006–015最多33张同步/投影控制表，016增加4张Auto表，017通知迁移后全部能力安装共47张MySQL表。这个数字包含保留旧JetStream处置表以及可选M4表，不是每个事件都访问全部47张表。最小M6最终产品安装schema+006+007+008+011+016+017；M4重建/切换再按官方入口安装009–015。

业务权威为Ticket、History、评论、创建意图、身份和规则配置。Checkpoint、处置、Watermark和投影控制证明传播/恢复边界。Redis额度可丢失后重建，但会放宽突发边界；它不是业务权威。Kafka组Offset保存消费进度，不能用MySQL回执数量或Lag总和代替。

## M1业务和身份：9表

| 表 | 主键/重要索引 | 内容及一致性边界 |
| --- | --- | --- |
| users | id；唯一(org,id)、auth_token_hash | 当前组织/角色/有效身份；跨对象外键携带组织，不接受请求角色 |
| login_accounts | user_id；唯一username | bcrypt密码哈希；账号规范化后查询 |
| user_sessions | token_hash；(user_id,expires_at) | 随机会话只存SHA-256，固定到期/撤销；不存原秘密 |
| teams | id；唯一(org,id) | 当前受理团队与有效性 |
| team_members | (team_id,user_id)；(org,user_id,active,team_id) | Agent的当前团队授权；不能用旧团队访问 |
| tickets | id；唯一ticket_no、(org,id)；创建人/团队状态/负责人/组织状态+updated_at DESC,id DESC | 当前权威状态、版本、生命周期；动作锁行并条件UPDATE |
| ticket_comments | id；唯一(org,ticket,id)、(ticket,version)；(org,ticket,created_at,id) | 原文、作者和关联工单版本；与Ticket/History同事务 |
| ticket_histories | id；唯一(ticket,version)；(org,ticket,version)、(org,operator)、(org,event_team) | 每版不可变Before/After、事件团队、原因、评论、来源与完整因果 |
| ticket_create_requests | 自增id；唯一(creator,request_id)、ticket_id；组织用户/组织工单 | 创建意图与内容摘要，预留/业务写/完成同事务；编号允许间隙 |

[CODE] 工单状态pending/in_progress/awaiting_confirmation/closed，文本长度/枚举/正版本等由领域规则和CHECK双重约束。History与评论同版本唯一，跨组织引用受复合外键约束；active用于失效，不靠物理删除引用对象。基础列表索引对应MySQL当前授权和降序排序，不使用ES原始计数。

### History的M6新增载荷

[CODE] origin为legacy/user/auto，causality为可空JSON。旧历史保持legacy/NULL；M6官方用户写带完整根，Auto写带继承链。新schema已含两列，旧schema由016官方安装器只在缺列时ALTER；部分列迁移明确报错，不猜测修复。

~~~json
{
  "format": 1,
  "origin": "auto",
  "root_event_id": "<64 lowercase hex>",
  "execution_id": "<64 lowercase hex>",
  "parent_execution_id": "<64 lowercase hex when depth exceeds 1>",
  "rule_set_revision": 1,
  "path": [{"rule_id": 1, "ticket_id": 100}]
}
~~~

示意中的第一步没有parent_execution_id，用户根没有current/parent且path=[]。身份以安装dataset/org/ticket/input_version/(rule)的SHA-256派生；它是稳定摘要，不是签名。默认深度8、硬16、默认2048字节、硬4096。path完整复制随同History INSERT，不增加独立SQL或逐层回查。该代价仍进入History、Binlog及Kafka字节，JSON物理存储大小以实际数据库测量为准。

## 同步控制：006/007/008共13表

| 表 / 迁移 | 主键与索引 | 当前职责 |
| --- | --- | --- |
| sync_cdc_checkpoint /006 | source_name | 旧捕获检查点；保留供显式接续，不是当前Kafka捕获位置 |
| sync_worker_state /006 | component | 当前capture/es/ck心跳、状态和最后错误；Auto当前通过真实组位点/进程/回执观察，没有独立持久心跳 |
| sync_deliveries /006 | stream_sequence；(status,last_seen_at)、event_id | 旧JetStream ES处置，当前不由Kafka路径写入 |
| sync_ck_deliveries /007 | LIKE sync_deliveries | 旧JetStream CK处置，独立保留 |
| sync_source_watermark /007 | source_name | 源提交的最新barrier及时间；M3/M4继续使用 |
| sync_consumer_watermarks /007 | component | 旧stream_sequence水位，保留 |
| sync_analytics_bootstrap /007 | pipeline | 旧JetStream历史初始化终点，保留 |
| sync_kafka_cdc_checkpoint /008 | source_name，LIKE原checkpoint | 当前已确认发布位置、源UUID、bootstrap完成 |
| sync_kafka_pipeline /008 | pipeline_name | 持久Topic名称/ID/分区数；丢失时Auto拒绝补建 |
| sync_kafka_es_deliveries /008 | id；唯一(topic,partition,offset)；status/time、ticket/version | ES投影成功/隔离/失败恢复记录，不代表Auto效果 |
| sync_kafka_ck_deliveries /008 | LIKE Kafka ES处置表 | CK独立终态；事实与状态两写完成后才推进 |
| sync_kafka_watermarks /008 | (component,partition_id) | 各组各分区已应用水位；向量不能求和当连续边界 |
| sync_kafka_analytics_bootstrap /008 | pipeline | 旧历史消息的分区终点向量 |

[CODE] 控制DML也写Binlog；CDC只把Ticket/同版History及源水位组装为业务/标记消息，其他表跳过解析，不代表没有日志IO。Auto没有独立Delivery任务表或持久心跳，只写终态回执/非法隔离，CLI读取真实Kafka组进度。无匹配仍读取目录/准确规则版本，不写回执或新Ticket。

## M4重建与切换：009–015共20表

| 表 / 迁移 | 主键与重要索引 | 合同 |
| --- | --- | --- |
| sync_rebuild_jobs /009 | job_id | 不可变目标/源/起点、阶段、快照哈希与报告；恢复先核对身份 |
| sync_rebuild_items /009 | (job_id,sequence_id) | 可恢复的独立快照条目，外键指任务 |
| sync_rebuild_offsets /009 | (job_id,partition_id) | 任务独立next_offset，不挪用在线消费者位点 |
| sync_rebuild_log /009 | id；(job_id,id) | 阶段/异常/恢复审计 |
| sync_business_write_gate /011 | gate_id=1 | OPEN/FROZEN、revision、exact freeze_id；业务事务持FOR SHARE |
| sync_projection_versions /011 | version_id；唯一generated active_slot | ACTIVE/PREPARED的不可变目标合同；至多一个ACTIVE登记 |
| sync_projection_progress_bindings /011 | component=es/ck | 原ACTIVE消费进度归属与版本外键 |
| sync_projection_control_log /011 | id | 冻结/登记/安装Auto/隔离重放等维护审计；不是任务队列 |
| sync_projection_handoffs /012 | handoff_id；唯一version_id、job_id | DRAINING到VERIFIED的消费接续合同 |
| sync_projection_handoff_partitions /012 | (handoff_id,component,partition_id) | 初始Offset确认与验证边界 |
| sync_projection_target_owners /012 | target_key | 物理目标owner/epoch/worker身份，合作写入与named lock |
| sync_projection_handoff_log /012 | id；(handoff_id,id) | 交接审计 |
| sync_projection_deliveries /012 | (version,component,topic,partition,offset)；status/time、event/partition | 候选按版本隔离的投影处置 |
| sync_projection_worker_state /012 | (version,component) | 候选组/owner/member/generation观察 |
| sync_projection_watermarks /012 | (version,component,partition) | 候选分区水位 |
| sync_projection_read_selection /013 | selector_id=1 | API当前读版本与单调read_revision，不改ACTIVE/PREPARED登记 |
| sync_projection_read_switches /013 | operation_id；唯一marker_id；(stage,operation_id) | PROMOTE/ROLLBACK意图和本次proof；015新增rollback_of/superseded_by |
| sync_projection_read_execution /014 | operation_id | 排空/提交/就绪/恢复的同机证据与哈希 |
| sync_projection_api_boots /014 | boot_id | API身份、read_revision、心跳及实际退出证据 |
| sync_projection_legacy_boots /015 | boot_id；(component,group_id,heartbeat_at) | legacy writer进程/成员观察，不是后端fencing |

010只增加History对账索引，不新增表。官方安装器区分已有索引；新schema已含该索引。M4表按需安装，安装不等于已登记目标/初始化读选择。目标named lock与owner epoch不提供ES/CK请求级fencing，未知远端writer与迟到请求是保留限制。

## M6自动化：016共4表

[CODE] 016的四张控制表保留原职责。最后一次产品补全通过017增加一张通知业务表；它不是待执行任务、运行状态或重试队列。

| 表 | 主键/索引 | 必须保存的信息与恢复证据 |
| --- | --- | --- |
| auto_catalog | organization_id | dataset、当前revision、enabled、disabled_through、legacy_through、取消generation墓碑、updated_at；按组织共享/排他锁线性化发布与新根选择 |
| auto_rule_sets | (org,revision)，目录外键 | 不可变config JSON、config_sha256、created_at；按准确旧版本恢复匹配，无需保存首次候选集合 |
| auto_event_receipts | (org,ticket,input_version)；(org,created_at)，工单复合外键 | input_sha256、最终result JSON、created_at；效果同事务，冲突完整回滚后重读 |
| auto_isolations | (topic_id,partition_id,record_offset) | 原始不可变payload、reason、created_at；正文最多512KiB，修改原位消息拒绝 |

[CODE] 回执result包含org/ticket/input_version/input_hash/revision、匹配Rule ID列表、胜出Rule/Execution ID（如有）、applied/skipped、reason和output_version（如有）。已完成输入换Offset仍读同一回执。物理隔离用Topic ID/Partition/Offset定位，因为未通过业务身份验证；两个不同正文占同位置不能被静默覆盖。

[CODE/RUNTIME] 新回执增加effect_kind和input_causality。工单修改成功为ticket_update并保存output_version；通知成功为notification，省略output_version。旧回执未保存新增字段时，执行查询从原输入History补齐因果，规则名称来自原冻结集合，不用当前编辑名称改写历史。

| 017通知字段 | 索引/约束 | 作用 |
| --- | --- | --- |
| id、organization_id、recipient_id | 主键id；(org,recipient,id)与(org,recipient,read_at,id) | 本人倒序列表、ID游标和未读计数 |
| ticket_id、title、body | 工单复合外键；同组织接收人外键 | 持久业务内容；读取时重新检查当前权限 |
| rule_id、rule_set_revision、input_version、execution_id、input_causality | (org,execution_id)唯一；冻结集合复合外键 | 同事件执行可追溯，不能用Offset改变效果身份 |
| created_at、read_at | DATETIME(6)，read_at初始NULL | 创建与已读；重复标记保持首次已读时间 |

[CODE/RUNTIME] 通知INSERT和最终回执在同一RC事务提交；不修改Ticket、History或评论。安装来源复用控制日志的install_notifications，丢失表或来源时拒绝启动。017安装保留维护冻结，替换API/Auto后按原exact freeze_id显式恢复；不重建已有数据或修改旧规则集合。

[CODE] 不保存候选匹配结果表、待执行表、running/lease/fencing任务状态、独立retry_count/next_retry_at、逐层路径表、Redis幂等锁或严格根预算。替代证据分别是不可变History+完整冻结集合、Kafka原Offset、MySQL原子回执、父因果载荷及有界单输出。累计重试计时在内存，进程退出后由操作者排障再显式重启；不是跨重启永久重试次数合同。

安装标志复用sync_projection_control_log的install_automation记录。若已安装却四表/因果列/目录丢失，API/Auto拒绝启动；若全部安装标记丢失但仍有user/auto历史，拒绝重新生成dataset。当前没有自动保留清理/删除接口，任意历史重放前必须保留旧配置、回执与源日志。

## Kafka Topic与消费者

[CODE] Topic格式ticketpulse.<schema>.tickets.v1。默认3分区（配置允许1–64），Key是十进制Ticket ID；snapshot/live/watermark沿既有Topic，没有新任务Topic。发布acks=all、Producer幂等、有限重试。演示默认副本1/minISR1，M4三Broker实验不改变默认单机部署。

| 用途 | Group/位置 | 推进条件 |
| --- | --- | --- |
| ES在线 | <topic>.es.v1 | 投影成功或持久隔离后同步提交下一Offset |
| CK在线 | <topic>.ck.v1 | 事实与状态完成或持久隔离后提交 |
| Auto | <topic>.auto.v1 | 最终回执/非法隔离持久，或确定无匹配/快照旧历史忽略；暂时失败不提交 |
| M4候选 | handoff中的版本化es_group/ck_group | 精确初始化pinned向量仅一次，之后按组真实Offset恢复 |
| M4重建Tail | job自己的sync_rebuild_offsets | 目标写成功后持久下一位置，不共享在线组 |

[CODE] Queue.Group只在明确Target配置时取候选组；Auto连接普通业务Topic并单独验证源/Topic身份，不跟随A/B读选择改变。冻结业务事务期间Auto也不得写；原输入保留直到显式恢复。Kafka演示保留-1并非无限磁盘，日志起点越过恢复位置时拒绝从新头继续。

业务消息包含当前Document、同版不可变History、Commit源/位置；因果放History正文，event_id Header仅用于运输诊断。换Offset/重启不改变业务键。Snapshot/旧历史和Watermark不触发Auto。

## Redis Key与Lua

[CODE] namespace为1–64位字母/数字/_/-。两个实例共享额度必须使用同namespace、同算法/速率/突发；用不同namespace会得到独立额度。Key精确格式：

| Key | 值 | 回收 |
| --- | --- | --- |
| {namespace}:token:global | token与at以竖线分隔的十进制字符串 | burst/rate+1秒 |
| {namespace}:token:org:<id> | 同上，组织独立桶 | 同上 |
| {namespace}:gcra:global | 微秒TAT | max(0,TAT-now)+1秒 |
| {namespace}:gcra:org:<id> | 组织独立TAT | 同上 |
| {namespace}:config | v1:algorithm:global-rate:burst:org-rate:burst | 当前成功申请涉及的最大额度恢复时间+1秒 |

Lua先Redis TIME，再读取签名/两状态，算两维度可用性；任一不足不写。允许时一个MSET写两状态及签名，再PEXPIRE。Lua运行不交错，但错误不自动撤销已写命令；完整MSET失败、损坏状态与OOM分别测试。TTL失败或响应不明可能已扣额度，按保守失败处理而不退款。

[CODE/INFER] 同Hash Tag把3Key放同Cluster Slot，满足多Key脚本约束，同时使全局配额集中在同槽/主节点。没有Cluster部署验收。单进程Lua原子不代表主从切换/丢状态之后仍有严格速率；本轮RDB/AOF关闭的重启实验明确重置burst。更改算法须停旧实例并等待旧状态/签名过期，不能换Key绕过额度。

客户端使用成熟go-redis，活动连接最多4、申请Context250ms、命令自动重试关闭。Quota与MySQLCOMMIT无分布式事务，失败可能消耗额度；已完成回执快读在Quota之前，正常重放不再申请。动作weight是配置额度，不是精确资源测量。

## ES与ClickHouse

[CODE] ES当前工单文档以Ticket ID为_id，严格external业务版本；相同/旧版本可识别为幂等冲突，新版本不能被旧消息覆盖。映射与查询见internal/search/elasticsearch.go，消费处理见internal/syncpipe/consumer.go；评论正文不索引。搜索候选必须经当前MySQL组织/团队/版本复核，不暴露ES原始total。

CK结构见db/clickhouse.sql，两表都是MergeTree ORDER BY(org,ticket,version)。ticket_events保存动作事实/事件团队/首次解决时间；ticket_states保存版本/当前团队状态。没有依赖后台merge的物理唯一性；SQL先按业务键归并事实、按最大版本取完整最新状态。投影A/B各有独立索引/CK空间与持久身份合同。

## 保留与成本边界

[CODE/INFER] 业务和History/回执/config不可随意删后继续旧日志重放；当前持续保留。控制表多索引会增加DML/Binlog和磁盘，M6没有新增任务领取/空扫描事务。每个assign效果3DML（Ticket/History/回执），comment4DML（另评论）；因果只增加同History字节。原ES/CK处置与心跳仍有控制写，事件链增加它们的负载，实际成本见 [最终交付](m6-final-delivery.md)。

[UNKNOWN] 长期增长、自动清理合同、跨机器部署、Redis failover速率边界未验收；它们保留为学习问题，不扩为新模块。
