# TicketPulse M6 最终开发、验证与项目收尾报告

2026-12-05 用户明确批准的最后一次产品补全已完成，当前产品结论、配置页面、站内通知、浏览器证据与再次冻结以 [最终产品交付](m6-product-delivery.md) 为准。下文保留 2026-12-03 技术功能完成时的原始结果和实验口径，“只有 assign/comment”及旧页面范围属于当时范围。原实验资产未改写。

M6 的有限自动化、持久因果链与 Redis 共享限流已经实现，并完成必要功能、故障与原功能门禁。最终项目状态为 **FEATURE_COMPLETE**，进入功能冻结，后续只修复正确性、部署与文档问题。裁决范围以 [功能冻结记录](feature-freeze.md) 和 [原始证据索引](m6-evidence-index.md) 为准。

本文根据当前工作区及真实组件结果编写。源码分支 feat/m6-final-automation，参考 HEAD b881aaf04b5d3964a6054ed6dac2e00055718e60；M6 改动尚未提交，没有推送或访问生产。CODE 是源码事实，RUNTIME 是本机真实观测，INFER 是有边界的解释，UNKNOWN 是尚未验证。

## 最终结论

- [CODE/RUNTIME] DIRECT_KAFKA 完成创建自动分配、负责人变化自动评论和有限转派组合；同一输入只选择一个优先规则，最多一个效果，没有 MySQL 待执行队列或任务 Topic。
- [CODE/RUNTIME] 业务效果、版本、History、最终回执同事务。稳定输入键是组织/工单/业务版本；换 Offset 重放、两执行者竞争、提交响应丢失及实际 SIGKILL 均保留一次业务效果。
- [CODE/RUNTIME] 原用户事务冻结不可变规则集合；子事件继承版本。普通编辑只影响新根，停用/删除/重新启用取消旧代次，当前权限与目标状态仍重新校验。
- [CODE/RUNTIME] 完整有界路径随 History → Binlog → Kafka，内存检查 RuleID+TicketID 重复与深度。用户独立操作新建根；已知自动化来源缺载荷时隔离。
- [CODE/RUNTIME] Redis 令牌桶为正式默认，GCRA 与本地桶可运行对照。全局/组织额度在一次 Lua 中共同判定与扣减，同命名空间混用配置或算法会拒绝。
- [RUNTIME/INFER] 限流控制了尝试速率并增加自动化延迟。本次小负载没有连接池等待，不能宣称已经证明普通 HTTP 保护或整体性能提升。
- [CODE/RUNTIME] 原业务、Kafka/ES/CK、Snapshot+Tail 和真实 A→B→A 通过最终门禁；M4 继续保留单机维护窗口、无请求级 fencing 等原限制。
- [UNKNOWN] Redis 主从切换、Cluster、跨主机 HA、长期公平性与峰值容量未验收。它们不进入后续功能开发。

## 全局架构与业务范围

下图为源码机制示意图，不是性能测量图。

~~~mermaid
flowchart LR
 U[用户及主管] --> API[Go HTTP / Cookie / 当前权限]
 API --> TX[(MySQL 业务事务)]
 TX --> H[工单 / History / 创建幂等]
 H --> CDC[Binlog CDC / 单实例锁]
 CDC --> K[(既有业务 Kafka Topic)]
 K --> ES[ES 独立组 / external version]
 K --> CK[CK 独立组 / 事实与状态]
 K --> AUTO[Auto 独立组]
 AUTO --> M[不可变规则集合匹配]
 M --> C[有界因果检查]
 C --> R[(Redis 全局与组织额度)]
 R --> S[本地在途上限]
 S --> ATX[(MySQL 效果与回执事务)]
 ATX --> H
 ES --> SEARCH[搜索候选 + MySQL 权限版本复核]
 CK --> ANALYTICS[规范去重与首次/最新指标]
 K --> REBUILD[M4 独立快照与 Tail]
 REBUILD --> AB[两套投影 / 对账 / 受控读切换]
~~~

| 里程碑 | 最终功能 | 当前职责 |
| --- | --- | --- |
| M1 | 创建/详情、认领/处理、解决/重开/关闭、转派/主管恢复、评论、三列表、密码会话/Web | MySQL 业务权威、版本冲突、当前权限与审计 |
| M2 | Binlog CDC、Kafka、ES external version、当前 MySQL 授权搜索、失败隔离与重放 | 已提交事件传播与最终一致搜索 |
| M3 | CK 不可变事实、最大版本状态、日/团队指标、独立消费者 | 重放/乱序下的规范统计 |
| M4 | Snapshot+Tail、Checkpoint/Offset/Watermark、对账、独立候选、A→B→A | 有维护窗口的可恢复投影重建与切换 |
| M5 | 有证据的连接复用、查询分页/聚合/候选批次优化 | 保留已经合入的局部修复与原容量边界 |
| M6-01 | 有限 ECA、规则编辑启停、集合冻结、原子回执 | 不依赖新任务状态库的可靠业务效果 |
| M6-02 | Root/Parent/路径、循环/深度限制、单输入输出1 | 有界单分支因果治理 |
| M6-03 | 本地桶/Redis 桶/GCRA、Lua 双额度、加权、取消退避、在途控制 | 共享资源尝试速率，非业务幂等 |

[CODE] 正式动作只有 assign 与 comment。assign 复用原领域转派规则、当前团队与有效 Agent 校验；comment 使用现有评论长度/权限语义，提升版本并记录评论关联 History。状态/类别/优先级等条件读取输入不可变 After，负责人变化由 Before/After 判断。规则最多32、优先级0–1000、权重1–100。权重是可解释的额度配置，不代表精确 CPU/SQL 成本。

[CODE] 最高优先级并列保存 priority_tie 回执。其他匹配规则的 ID 在同一回执中，只有胜出规则可执行；胜出规则后来停用或无效时不改选其他规则。不会静默随机选择或恢复多个 Action 的部分成功。

## 可靠执行与配置冻结

### 事件合同与执行身份

[CODE] 用户写入在原 MySQL 事务早期读取组织目录并持有共享锁，业务行锁随后获取；读取的是完整集合修订，不在消费时选择“当前命中集合”。每次独立用户操作以数据集身份、组织、工单、业务版本生成 SHA-256 根身份。执行身份再包含 Rule ID。Kafka Offset、Binlog 日志 ID、重试次数只是运输或诊断信息。

~~~go
func Process(record Record) error {
    event := validateSourceHistoryAndCause(record)
    if event.IsSnapshotOrWatermarkOrOldLegacy() { return nil }
    set := cache.GetExact(event.Organization, event.Cause.RuleSetRevision)
    // 缓存缺失必须读取和校验原版本，失败留在 Kafka。
    selected := set.Select(event.History)
    if selected.NoMatch() { return nil }
    if receipt := ReadReceipt(event.BusinessKey()); receipt != nil {
        return VerifySameInput(receipt, event.History)
    }
    if causalAllows(selected) && liveCancellationAllows(selected) {
        if err := quota.Try(event.Organization, selected.Weight); err != nil {
            return PausePartitionWithRetryAfter(err)
        }
    }
    if !TryLocalSlot() { return RetrySoon }
    defer ReleaseLocalSlot()
    return ExecuteShortTransaction(event, set, selected)
}
~~~

[CODE] 执行器事务为 READ COMMITTED：先维护闸门与当前目录共享锁，再锁当前规则操作者与工单。当前版本必须等于输入版本，目标人员须是同组织、当前有效团队的 Agent。效果完成后最后插入唯一回执。回执冲突先显式回滚整个事务，再读取胜者；不能在冲突事务中继续提交业务修改。

~~~go
begin transaction
require OPEN business gate
lock/read current cancellation catalog
require current operator still active manager in same organization
lock ticket FOR UPDATE
if ticket.version != input.version: receipt = stale_input
else if valid effect:
    update ticket version/state
    insert comment when needed
    insert History with inherited bounded Cause
insert FINAL receipt with UNIQUE(org,ticket,input_version)
commit
// unique conflict: rollback all, read winner
// COMMIT unknown: read durable receipt; unresolved outcome keeps Offset
~~~

[CODE/RUNTIME] COMMIT 之前错误回滚所有写入，COMMIT 之后丢响应由重放读回。实际子进程在 before_commit 与 after_commit 使用 SIGKILL，前者回执不存在、工单v1；后者回执存在、工单v2；恢复均得到唯一v2与两条 History。Kafka 提交前中断会重读同一键。多消费者竞争即使越过快速回执读取也只产生一次效果。

[RUNTIME] 最终补验通过真实用户行锁固定两种并发顺序：用户评论先提交时Auto保存stale_input，工单v2且用户新根保留；Auto分配先提交时用户旧版本评论返回VERSION_CONFLICT，工单v2且评论未写。另一个真实执行器先保存无效目标终态后，原执行器虽已暂写效果，末尾回执唯一键冲突仍完整回滚，工单v1/一条History/一条胜者回执。证据在 runs/concurrency-final-20261203T124506Z，没有改生产事务或业务接口。

### 版本与禁用

[CODE] auto_rule_sets 保存不可变 JSON 与摘要，缓存按组织/修订索引，最多64份；无删除缓存即可处理普通编辑，因为新事件已经携带新修订。每条输入仍读取当前目录，用来验证数据集身份及取消代次；执行事务再读同目录关闭禁用竞态。这不是“每条消息零 SQL”。

[CODE] 普通编辑保持同 Rule ID 的代次，旧事件执行旧版本；停用、删除、重新加入、重新启用改变取消代次，旧代次不恢复。目录墓碑最多128个身份且不自动删。模块停用记录 disabled_through，旧集合永久取消。新的规则不会被“只检查缓存命中规则”的策略漏掉，因为冻结的是完整集合修订。

[CODE] 无命中可以不写回执的前提是：输入不可变、集合修订确定、完整集合可读取、匹配纯函数语义固定。代码版本的 Semantics 当前为1；未来若改变解释语义必须保留旧版本解释或显式拒绝，功能冻结阶段不开展新语义。

[CODE] 安装保留持久冻结，旧 API 进程必须替换后显式恢复。来源 legacy 的记录只允许位于安装时保存的历史上界；新 legacy 隔离。已有因果历史而配置/回执元数据缺失时拒绝启动或重装，避免重新生成数据集身份。

## 持久因果治理

[CODE] History 保存 format、origin、root_event_id、execution_id、parent_execution_id、rule_set_revision 及 RuleID+TicketID 路径。子效果同事务追加一格路径；重试已完成输入直接读回执，未完成输入从原父载荷再算，不会重复追加。路径默认最多8步、硬上限16，JSON默认2 KiB、硬上限4 KiB。没有逐层路径回查表或额外路径事务。

[CODE] 同一分支中出现过相同 RuleID+TicketID 就拒绝；没有重复但路径已达深度也拒绝。相同规则作用于不同工单在纯算法中不是同一节点，正式动作只作用于当前工单，跨工单级联输入会隔离。一个根最多形成一条效果链，深度D给出最多D个额外效果和至多1+D倍业务事件。

[INFER] 这是保守运行时执行约束，不是静态规则图的精确环判定。可能自然收敛的重复节点也会停止；合法独立用户操作不同根可再触发同规则。静态 DAG 无法覆盖动态目标与业务条件；仅深度不能解释短循环，仅规则去重不能保护所有不同节点延展。当前“路径+深度+单输出1”足够，无需严格全根共享预算。

| 场景 | 证据/结果 | 边界 |
| --- | --- | --- |
| A→A、A→B→A、A→B→C→A | 纯算法各1/2/3效果后循环拒绝 | 无保护合成对照外部最多12效果 |
| 不重复但超过深度 | 合成深度4停止；真实深度1拒绝第二规则 | 深度限额不是循环判断 |
| 真实有限转派链 | 创建→分配3→分配11→分配3，下一同规则拒绝；最终v4 | 用已有领域动作，没有新增测试业务接口 |
| 独立用户操作再触发 | 新根，正常产生两效果后再次终止；最终v7 | 不共享先前根的去重集合 |
| API/CDC/Auto实际重启 | 待处理根继续完成，原根/父/路径完整 | 不代表 MySQL/Kafka集群 HA |
| 换 Offset 重放 | 回执验证，业务版本不再增加 | 消息物理重复仍有运输/读成本 |
| 缺载荷/截断/非法ID/错误Parent/超限 | 持久隔离，不建空根继续 | 隔离正文不可通过CLI改写 |
| Snapshot/旧历史/A-B切换 | 不意外执行 | 人工将旧snapshot改live不在恢复合同内 |

根/执行 SHA-256 是稳定身份摘要，不是消息真实性的密码学签名。生产源/Topic ACL 是信任边界；本机使用归属核查和源 UUID。刻意伪造整份一致载荷的恶意写入不是已验证威胁模型。

## Redis 与本地资源控制

[CODE] 本地桶在互斥锁内同时计算两额度，有界组织状态最多4096，闲置足够恢复的桶才回收。Redis 两 Lua 以 Redis TIME 取微秒时间，令牌桶保存 token/time；GCRA保存理论到达时间 TAT。两个维度先算再判，任一不足不扣减；通过一个 MSET写全部状态，再设置 TTL。

[CODE/RUNTIME] Lua 原子执行不代表出错自动回滚。实现曾因顺序写两维度存在部分扣减风险，已改为先完整计算、一个 MSET写入；配置不一致、错误类型/损坏状态、noeviction OOM均验证不部分扣减。SDK连接最多4、申请250ms；禁用自动命令重试，SDK拨号仍有有限尝试。

| 算法 | 计算 | RetryAfter/回收 |
| --- | --- | --- |
| 本地/Redis令牌桶 | token=min(burst,token+elapsed×rate)；足够时减weight | 缺额/rate；Redis TTL=burst/rate+1秒 |
| Redis GCRA | interval=1/rate；nextTAT=max(now,TAT)+weight×interval；nextTAT≤now+burst×interval才通过 | nextTAT−allowAt；TTL=剩余虚拟积压+1秒 |

[CODE] 令牌桶的 Key 为 `{namespace}:token:global`、`{namespace}:token:org:<id>`、`{namespace}:config`；GCRA 将前两个 Key 中的 token 换为 gcra，配置 Key 仍共用。所有 Key 同 Hash Slot 才能在 Redis Cluster 一次判定；全局额度也让该槽成为热点。当前不部署Cluster。签名跨算法共用，同命名空间不能同时运行两种额度算法，否则拒绝。

[CODE] 配额申请在本地在途和业务事务前。配额不足返回 RetryAfter+抖动，只暂停失败分区，单次暂停最多2秒；Auto空闲Poll按最近暂停期限唤醒。每分区有界顺序处理，固定批次16、最多一goroutine/被抓取分区；没有内存任务等待队列。事务Context2秒，在途默认2。累计输入预算30秒，耗尽停止，未完成Offset保留。批次仍等待本批各分区完成，慢SQL或Redis请求会有有界批次影响；没有任意慢任务隔离承诺。

[INFER] 配额扣减与COMMIT不用分布式事务。网络超时按额度可能已消耗处理，动作失败和本地slot拒绝不退款，重试可能再消耗额度。它降低资源利用率但保守保护MySQL。已完成回执在申请前读取，所以正常已完成重放不重复消耗；并发首次竞争可能多扣额度但不多业务效果。

[RUNTIME/UNKNOWN] 单Redis进程串行Lua可共同限制两客户端；重启无RDB/AOF后额度重置，允许新burst。未知响应、主从切换和丢状态可能违反跨故障的严格速率上界。Redis不负责业务结果、锁或回执；没有“任意故障全局严格一致限流”的结论。

## 验证结果与原功能回归

M6总门禁16项PASS，最终并发与回执冲突补验另2项PASS；另有一个只由父测试启动的SIGKILL子入口直接SKIP，不代表缺失父验证。规则/因果算法独立记录；真实MySQL、Kafka、Redis、API/CDC/Auto二进制和Chrome验证分开。测试使用随机隔离数据库，业务数据/故障时间线/消息位置保存在 artifacts/m6-final，未连接生产。

| 门禁 | 最终结果 | 原始证据 |
| --- | --- | --- |
| M6业务、回执、配置、权限、因果、故障 | 16 PASS | runs/20261203T120655.583547Z-m6/m6.log |
| 用户/Auto同时在途、回执冲突完整回滚 | 2 PASS | runs/concurrency-final-20261203T124506Z |
| 安装来源丢失与禁止重装补验 | PASS | runs/metadata-final-20261203T120922Z |
| 原M1–M4 MySQL回归 | 70项通过；8项ES分配门禁失败后定向8项全通过 | runs/20261203T113111.350671Z-regression；targeted-es-20261203T113646Z |
| 同步模块真实回归 | PASS | targeted-es-20261203T113646Z/sync-final.log |
| 原A→B→A与启用Auto往返 | 2 PASS；两套投影差异0 | runs/20261203T111916.848729Z-switch |
| 当前源码race/vet/依赖/Python | PASS | runs/20261203T122754.016691Z-static |
| 含最终补验的所有集成标签vet/构建/Python | PASS | final-checks/20261203T124748.809287Z |
| Chrome完整业务回归 | 3 PASS；创建幂等、v8历史、Search、Gold、原权限 | project/20261203T114935.355412Z/browser/2026-12-03T11-56-31-521Z |
| 本轮交互项目启动/停止 | 五进程运行与实际退出，数据保留 | project/20261203T114935.355412Z及marker |
| 所属四组件恢复与数据缺失拒绝 | PASS；原源身份/六回执保留 | environment-resume/20261203T124100.514472Z |

原功能回归不是“所有历史大规模性能实验重新运行”。M5的已经合入SQL/客户端修复保持；CDC/Consumer/Refresh性能原型继续是DEFER资产，未重新开发。M4单机受控切换限制没有被M6扩大。

## 固定规模的全链路成本

[RUNTIME] 最新三组每组12个用户根、50ms计划间隔，规则相同、各独立随机源，无峰值搜索。disabled表示没有Auto消费者，配置和因果安装仍在；不是未安装M6源码的绝对旧版本基线。每组只跑一次有效样本；修复夹具失败后保留全部旧日志。本组使用race与短时general log，不宣称生产延迟。

| 模式 | HTTP创建P50/P95/P99 ms | Auto完成P50/P95/P99 ms | 实际额外效果 |
| --- | --- | --- | ---: |
| 无Auto消费者 | 3.302 / 5.358 / 5.665 | — | 0 |
| Auto，无共享限流 | 11.560 / 16.190 / 17.086 | 92.917 / 140.879 / 152.538 | 24 |
| Auto，Redis8额度/s、burst2 | 2.871 / 13.891 / 16.602 | 1830.930 / 2470.790 / 2487.226 | 24 |

HTTP为客户端完成时间；Auto延迟从MySQL创建时间到最后回执的数据库时间。Search首见P95分别645.285/1321.925/1203.186ms，采样在创建序列后轮询且有50ms间隔，是观测上界，不是精确刷新时刻。MySQL各池WaitCount增量均0；没有足够资源竞争证据证明限流保护HTTP，尾延迟差异不可因一次样本归因于限流。

以下SQL采用完整general log Query/Execute和所有该随机源连接的只读复核，不使用遗漏预处理执行的摘要表。包含Search轮询、验收查询、事务设置与控制语句；单纯业务DML成本另按源码解释。

| 模式 | SQL总/SELECT/DML | 业务COMMIT/控制写COMMIT | Binlog字节/原始事件 | Kafka业务/水位消息 |
| --- | --- | --- | --- | --- |
| 无Auto消费者 | 469 / 193 / 168 | 12 / 96 | 98,178 / 612 | 12 / 0 |
| Auto，无共享限流 | 1,422 / 634 / 494 | 36 / 311 | 332,340 / 1,927 | 36 / 3 |
| Auto，Redis | 1,584 / 761 / 520 | 36 / 313 | 333,334 / 1,937 | 36 / 3 |

表中控制COMMIT按Binlog事务内表映射归类；读快照不进Binlog。Binlog包括Table_map、Query、GTID、Rows和Xid的原始事件，不等于业务消息。12个创建事务各有请求预留/完成两次写、ticket/History各一次；24个Auto效果另有ticket/History/回执，12个评论额外写评论表。效果链使业务事件由12→36，ES PUT与CK事实/状态各12→36；放大倍数3来自两效果，不由消息重复或无变化跳过产生。

Redis组75次申请、51次额度暂拒；平均Allow0.225ms，是回环SDK调用时间，不是单Lua CPU。组间窗口不同导致水位/心跳不同，Binlog和控制SQL不能相加为当前系统容量。Kafka值字节分别17,879/68,112/68,118，未计协议包、Key/Header、复制流量。完整每条样本见 runs/20261203T121422.509104Z-experiment；SQL应读同目录 *-complete-sql-audit.json，原文件的不完整连接快照保留以便学习。

[CODE/INFER] 令原始用户根速率λ、平均额外实际效果E，则业务事件速率λ(1+E)。本合同单输出1且深度D，E≤D，因果最大放大≤1+D。拒绝回执没有新ticket版本，不触发业务CDC；重复输入只读回执，没有新效果；无匹配不写回执。每个成功Auto效果增加一个业务事务、一个回执INSERT、零路径独立事务；分配3条DML，评论4条DML。

[CODE] Auto当前成功路径有目录读、Consumer回执快读、执行器回执快读、事务目录再校验，以及人员/工单/团队校验。两个回执快读是跨Quota等待保持幂等边界的成本，未宣称已经优化合并。没有命中也要验证输入与当前目录，缓存只省旧集合SQL，不等于所有状态可放内存。

## 双客户端限流对照

[RUNTIME] 2个独立客户端，每个240次申请、间隔25ms，总480次，约5.976秒。rate10、burst4，weight1，供给充分；本地两个桶共126通过，Redis token/GCRA各63通过。满足共享上界 burst+rate×elapsed，未出现倍增额度。

| 模式 | 通过/拒绝 | 平均Allow µs | SDK命令/发送/接收字节 |
| --- | --- | --- | --- |
| 本地桶 | 126 / 354 | 无网络 | 0 |
| Redis token | 63 / 417 | 411.165 | 490 / 127,708 / 7,881 |
| Redis GCRA | 63 / 417 | 355.500 | 490 / 126,268 / 7,882 |

记录包含连接建立/PING/脚本缓存命令；Lua内部GET/MSET/PEXPIRE没有经过网络，不算SDK命令。两算法返回相同额度，不据平均时延给性能优劣排名。权重2、热点组织不足而正常组织仍可使用全局剩余额度、取消、TTL、配置冲突、损坏状态、OOM和真实Redis重启另有定向证据。组织额度证明成本受限，不证明严格公平调度。

## 失败经验与适用边界

| 实际问题 | 修正/证据 | 后续合同 |
| --- | --- | --- |
| ES默认百分比/13GiB低水位使新索引无法分配 | 本轮仅所属ES调整为10/9/8GiB；定向失败项全通过 | 预算门禁先于服务水位，保留失败日志 |
| 旧统计测试日期窗口已结束 | 用当天的右边界；Gold人工窗口未改 | 动态测试与固定Gold区分 |
| SQL摘要遗漏prepared执行；初始线程清单漏闲置连接 | Query/Execute与所有源Connect记录复核 | 完整计数不以0写入误报 |
| 效果完成瞬间Lag=0但末尾CDC未发布 | 先确认最终CK事实，再逐分区位点 | 完成条件同时检查业务和传播 |
| Lua可能部分写后报错 | 先算两额度，一个MSET，OOM/损坏状态测试 | Lua原子不等于错误回滚 |
| 新迁移后旧进程仍可写legacy | 安装保留冻结，替换进程后恢复 | 不自动开放写入 |
| 两种算法同namespace形成两额度 | 共用跨算法配置签名并拒绝混用 | 切换算法显式排空旧状态 |
| 浏览器夹具已登录跳转、误从closed重开 | 清理测试会话、遵守awaiting_confirmation合同 | 修测试，不扩正式接口 |

[CODE] 本轮没有外部RPC、长任务、定时SLA动作、跨工单合流、严格根预算、异常规则自动停用或公平队列。无需引入MySQL任务队列/Redis锁/工作流平台。规则版本、History和回执当前持续保留，不能随意清理后重放。[UNKNOWN] 未来缩短保留窗口后的恢复合同尚未设计或验证，不进入后续功能开发。

## 学习与冻结

完整源码阅读、底层原理、异常推演和三层面试追问见 [TicketPulse 项目全量技术学习手册](ticketpulse-technical-study-manual.md)。表/索引与组件配置见 [最终数据结构](final-data-model.md)，运行命令见 [M6运行手册](m6-runbook.md)，具体函数行号与取舍分别在 [阅读地图](final-source-map.md) 和 [技术决策](final-decisions.md)。所有本轮报告仅含TicketPulse与公开组件行为，不复制企业内部源码或材料。

[RUNTIME] 本轮隔离五业务进程和MySQL/Kafka/ES/CK/Redis已停止，所有所属端口关闭，数据与证据保留；历史实例未被选择。恢复后原源身份与六条回执不变，关闭证明见 final-closeout/20261203T125221.680537Z。最终源码SHA-256清单记录未提交工作区，不以基线HEAD替代实际M6代码。

[INFER] 三个M6故事可以独立讲清：跨日志重放的一次业务效果、跨数据库的持久因果约束、双额度共享限流与错误/故障边界。讲述时用具体源码和实际失败结果，不把受控实验写成生产事故，也不提前包装未实现能力。
