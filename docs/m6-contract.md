# M6 最终开发合同

[CODE/RUNTIME] M6是TicketPulse最后一个功能里程碑，采用DIRECT_KAFKA。正式范围为单输入、单工单、最多一个实际效果；创建自动分配、负责人变化自动评论，以及同一领域转派动作的有限组合。最终门禁与冻结状态见 [交付报告](m6-final-delivery.md) 和 [冻结记录](feature-freeze.md)。

## 执行与配置

[CODE/RUNTIME] 2026-12-05 经用户明确批准，增加配置页面、已有状态变化触发器、notify 与消息中心。新集合 semantics=2，旧集合 semantics=1 保持编码、摘要和原解释。通知仅 INSERT 通知与最终回执同事务，省略 output_version，不更新工单、不写 History、不创建新工单因果事件；其他动作继续使用下述工单修改事务。完整边界见 [产品补全合同](m6-product-contract.md)，验收见 [最终产品交付](m6-product-delivery.md)。

- [CODE] 原用户业务事务以目录共享锁冻结完整不可变集合修订，子事件继承；普通编辑只影响新根。条件只读取不可变History，缓存缺失必须回源并校验摘要，不能视为无规则。
- [CODE] 最多32规则、优先级0–1000；最高并列保存priority_tie回执。匹配ID记录在同一回执，胜出规则停用或无效时不改选其他规则，单输入不恢复多个Action。
- [CODE] 原用户身份由服务器读取。Auto操作者是当前配置编辑主管，执行时重新校验有效性/组织/角色、目标Agent/团队与当前工单版本；版本不等于输入则stale_input终态，不覆盖用户后续修改。
- [CODE] 普通编辑保持Rule ID代次；停用/删除/重新加入/重新启用取消旧代次。模块停用记录disabled_through，重新启用不复活旧集合；墓碑最多128个身份，不自动清理。
- [CODE] 工单修改的效果、版本、评论（如有）、History与最终回执同RC事务；通知仅通知INSERT与回执同事务。回执末尾唯一INSERT失败必须完整回滚再读胜者。稳定键为org/ticket/input_version，输入摘要包含数据集和不可变History；不依赖Offset、日志ID、重试或Redis。
- [CODE/RUNTIME] COMMIT未知读持久回执，仍不明保留Offset；提交后重启和换Offset重放回到同一终态，不追加路径或效果。
- [CODE] snapshot和watermark不执行。legacy只允许安装保存的历史上界；新legacy隔离。user/auto缺少或损坏载荷隔离，不重置根。修订0用户根不执行。
- [CODE] 无命中不写回执的前提为不可变输入、完整冻结集合可读、支持的semantics=1/2匹配纯函数。仍有当前目录SELECT与源校验，不宣称零SQL。

## 因果与流量

- [CODE] History完整JSON包含format/origin/root/current/parent/revision和RuleID+TicketID路径，同原History INSERT保存，真实CDC传播。默认深度8、硬16；默认2048字节、可配置512–4096；输出固定1。
- [CODE/INFER] 已出现节点与最大深度分别拒绝，属于保守运行时约束。正式动作仅关联当前工单，notify为终端通知效果；同规则不同Ticket的正确性只在纯算法测试，不宣称精确发现所有自然收敛逻辑环。
- [CODE] Redis只管理额度，正式默认令牌桶，GCRA/local为可运行对照，none只用于受控无保护基线。全局/组织在同Lua先判定，一个MSET共同扣减，同Hash Tag；配置签名跨算法共用，拒绝同namespace混用。
- [CODE] Quota先于本地在途及SQL事务。Redis申请Context250ms、最多4活动连接；RetryAfter加抖动、分区暂停10ms–2s，事务Context2s，在途默认2（1–16）。累计单输入重试默认30s（1s–5min），预算耗尽停止且Offset不提交，操作者显式恢复。
- [CODE/INFER] Redis不明响应按可能扣减处理，失败不退款，重试可能再消耗。Redis不可用不无限放行，不用锁代替MySQL原子回执；重启/故障切换不提供跨故障严格速率承诺。
- [CODE] 禁止新增任务Topic、MySQL持久队列、通用工作流、新微服务和严格全根共享预算。无保护对照只在外部最多12效果的合成实验内运行。

## 安装与维护

[CODE/RUNTIME] 016官方安装器要求011，以持久冻结增加缺失History列及四Auto表，记录legacy上界、dataset和安装来源；不自动解除冻结。全部旧API写入进程替换后按exact freeze_id显式恢复。安装元数据丢失或已有因果历史而来源丢失时拒绝启动/重装，不重新生成执行身份。未安装M6的M1–M5旧实例仍按原合同运行。

## 阶段与最终门禁

| 阶段 | 必要验证 | 已保存证据 |
| --- | --- | --- |
| M6-01 | 规则/配置/权限，MySQL原子/并发/提交不明，Kafka真实Offset/重放 | 16项总门禁中的可靠执行组，真实SIGKILL父测试 |
| M6-02 | 算法与真实CDC分开；循环/深度/独立根/重启/非法载荷 | governance.log、causal与process JSON |
| M6-03 | 双Redis客户端、加权/多维/等待/取消/OOM/实际重启、全链对照 | flow.log、distributed-rate.json、12根三组成本 |
| 最终 | 原业务与M2/M3/M4回归、Chrome、静态、部署恢复、最终文档 | 最终交付及证据索引 |

[RUNTIME] 最终真实M6门禁16PASS，并发与回执冲突补验另2PASS，子进程直接入口按设计SKIP；算法和Redis分别报告。原回归中8项ES分配失败保留，修正所属环境后8项定向PASS；未把失败删除或改写成一次全绿。最终源码race/vet/module/Python通过。当前适用边界和未知事实均保留，冻结后只修正确性、部署与文档。
