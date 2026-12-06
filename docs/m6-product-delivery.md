# M6 最终产品体验交付

自动化规则配置、状态变化通知、站内消息中心和可读执行记录已完成，并通过真实 Chrome 的 A/B/C 业务闭环。项目继续为 **FEATURE_COMPLETE**；这是用户批准的最后一次产品补全，随后停止功能扩张，进入源码学习与面试准备。分支仍为 feat/m6-final-automation，未提交、未推送。

CODE 表示源码事实，RUNTIME 表示真实组件观测，INFER 表示有边界的解释，UNKNOWN 表示未验证。实现基于本轮开始时的完整未提交工作区；原 M6、M4/M5 和已裁决实验资产保留，未从旧 HEAD 重建 M6。增量 Diff 和最终源码身份见本报告末尾。

## 产品参考与实际页面

[RUNTIME] 已访问授权 Meego 测试页面，观察规则卡片、编辑、语义化结构、触发器选择、通知接收人与内容，以及执行记录筛选。条件控件和真实失败记录的完整交互尚未核实，见 [参考调查](m6-product-reference.md)。TicketPulse 页面、图标、字段和交互独立实现，没有复制企业源码、图片、组件或品牌素材。

[CODE/RUNTIME] 主管在 `/automation` 新建、编辑、启停和删除本组织规则。编辑器采用纵向 ECA，状态、类别、优先级、团队、负责人和未分配条件按“且”组合，保留已有 assign/comment，并增加 notify。列表明确提示最高优先级胜出、最高并列拒绝、胜者失败不改选。页面提交 expected_revision，去除服务器操作者与代次；409 或结果不明保留草稿，读取并展示最新内容后，由用户再次明确应用和保存。

![规则列表](../artifacts/m6-product-20261205/screenshots/automation-rules.png)

![纵向规则编辑器](../artifacts/m6-product-20261205/screenshots/notification-editor.png)

[CODE/RUNTIME] 顶部消息图标提供未读数量，消息中心支持单条已读、全部已读和点击工单。查询与已读修改严格限制当前用户；正文每次读取重新核对当前工单权限，失效时隐藏工单ID、标题、正文与来源。页面加载和可见页面每30秒查询，不引入 WebSocket、外部通知或新中间件。

![消息中心](../artifacts/m6-product-20261205/screenshots/unread-notification.png)

## 通知事务与旧合同

| 效果 | 同一个 MySQL 事务 | 成功回执 | 后续业务事件 |
| --- | --- | --- | --- |
| assign/comment | 当前校验、工单版本更新、可选评论、History、最终回执 | applied、effect_kind=ticket_update、output_version | 真实 History → CDC → Kafka，可继续级联 |
| notify | 当前校验、通知 INSERT、最终回执 | applied、effect_kind=notification，省略 output_version | 无新工单版本、History 或工单 CDC；通知是终端效果 |

[CODE] 两个分支都经过原不可变集合、当前取消代次、主管/组织/工单版本检查、因果重复与深度限制、Redis 共享额度和本地在途控制。通知还校验当前接收人有效且有权查看工单。回执唯一键仍为组织/工单/输入版本；通知另以组织/执行身份唯一。回执冲突完整回滚通知，COMMIT 结果不明依靠持久回执恢复，持久终态之后才确认 Offset。

[CODE/RUNTIME] 新规则集合使用 semantics=2，旧 semantics=1 的编码与摘要输入不变，旧版本不接受新动作或触发器。真实升级测试证明：编辑新集合后，已冻结的旧输入仍执行原目标。notify 保存输入因果和当前执行身份，不把新的路径写入 History，因此原工单事件的根身份校验继续成立。ES/CK 不消费通知或回执表，统计不把成功通知误计为新工单版本。

[CODE] 状态触发器读取已有 Before/After：进入待确认和关闭要求真实状态变化；重开还要求现有领域重开动作。通知接收人限定创建人或当前负责人，一个动作产生一条通知。标题/正文只允许 {{ticket_no}}、{{title}}、{{status}}、{{priority}}，不执行表达式或 HTML；超长展开明确拒绝。

## 真实业务闭环

| 场景 | 实际操作与结果 | 证据 |
| --- | --- | --- |
| A 自动分配与通知 | 页面配置创建分配和负责人变化通知；用户真实提交网络工单，工单 v1→v2，产生真实分配 History/CDC/Kafka；负责人看到1条未读，点击后仍为v2 | Chrome A、MySQL、Kafka、通知与回执 |
| B 解决通知 | 页面配置进入待确认通知创建人；工程师开始处理并解决，工单v2→v3→v4；创建人收到处理完成消息，点击仍为v4 | Chrome B、消息中心、状态 History与通知回执 |
| C 防循环与独立根 | 页面配置两条合法转派规则，级联到v4后以cycle_detected终止；执行页显示路径与拒绝原因。停用规则后，主管独立转派开启新根，最终v6；两条循环规则均已停用 | Chrome C、循环回执、独立用户根与停用截图 |

[RUNTIME] 四张演示工单最终版本为2、4、2、6，共14条业务 History；真实 Kafka 中这四张工单也恰有14条业务事件，CK规范版本数一致，ES最新版本一致。另有5条通知及5条通知成功回执；总回执13条，包含循环拒绝。三个组的逐分区已提交位置均追平。Topic总记录包含原种子快照和已有周期水位，不能拿总记录数当通知或工单操作数。

![循环终止解释](../artifacts/m6-product-20261205/screenshots/cycle-explanation.png)

## 测试与可复核证据

| 验证 | 实际结果 | 入口 |
| --- | --- | --- |
| 新通知/升级集成 | 8 PASS，race；原子回滚、提交响应丢失、8执行者竞争、回执冲突、用户隔离、当前权限、状态生命周期、版本并发、Redis与在途、旧集合升级、实际SIGKILL、真实Kafka换Offset | [通知集成日志](../artifacts/m6-product-20261205/checks/product-integration-final.log)、[结构化证据](../artifacts/m6-product-20261205/backend-final) |
| 原 M6 门禁 | 18 PASS，1个子进程入口直接SKIP由真实父测试调用；因果及Redis门禁通过 | [M6摘要](../artifacts/m6-final/runs/20261205T154620.114421Z-m6/summary.json) |
| 原业务/CDC/ES/CK定向 | 10 PASS，race；生命周期、权限、评论、部分发布恢复、快照重叠、搜索分页、CK重复/乱序及独立消费者 | [定向日志](../artifacts/m6-product-20261205/checks/directed-regression.log) |
| Chrome | 4 PASS；A/B/C、启停删除、冲突保留与核对、白名单验证、主管权限、已读及ES/CK Gold | [最终浏览器报告](../artifacts/m6-product-20261205/browser/2026-12-05T15-51-07-317Z/report.json) |
| 最终静态 | 产品包race、vet、依赖校验、Python检查通过 | [静态摘要](../artifacts/m6-final/runs/20261205T155358.641070Z-static/summary.json) |
| 数据与位点 | 14个业务版本在MySQL/Kafka/CK一致，ES最终版本一致，通知不增加版本 | [验证摘要](../artifacts/m6-product-20261205/runtime-final/verification.json)、[MySQL](../artifacts/m6-product-20261205/runtime-final/mysql.json)、[Kafka](../artifacts/m6-product-20261205/runtime-final/kafka.json) |

[RUNTIME] 失败没有改写：最初直接 go test ./... 会把旧实验的混合 package 资产纳入，失败发生在这些保留目录；产品包普通测试通过，最终使用项目明确的产品范围跑race/vet。一个解决用例遗漏开始处理步骤，被领域规则正确拒绝后修正。首次启动探针读取过早，进程后来实际就绪，脚本已改为有界轮询。vet 的未命名字面量已改为字段名。Kafka只读取证的200条上限被已有周期水位超过，调整为有限2000条；不产生新业务负载。原失败及后续证据都保留。

## 关键调用链与交付

[CODE] Web规则表单 → Cookie/CSRF配置 API → SaveAutomation目录CAS与服务器身份 → 用户事务冻结集合 → History/Binlog/Kafka → AutoConsumer校验、匹配、额度、在途 → ExecuteAutomation → autoNotify或原工单修改分支 → 最终回执COMMIT → Kafka确认。消息中心 → Notifications当前身份及权限快照 → ReadNotifications本人已读事务 → 原工单详情授权。执行页从原回执和原冻结集合恢复名称与路径，没有新追踪平台或执行状态机。

| 材料 | 入口 |
| --- | --- |
| 明确不变量与测试计划 | [m6-product-contract.md](m6-product-contract.md) |
| 数据结构与索引 | [final-data-model.md](final-data-model.md) |
| 源码阅读地图 | [final-source-map.md](final-source-map.md) |
| 技术学习与追问 | [ticketpulse-technical-study-manual.md](ticketpulse-technical-study-manual.md) |
| 相对本轮开始工作区的增量 Diff | [product.diff](../artifacts/m6-product-20261205/product.diff) |
| 最终源码清单与快照 | [source-manifest.json](../artifacts/m6-product-20261205/source-manifest.json)、[final-source.tar.gz](../artifacts/m6-product-20261205/final-source.tar.gz) |
| 再次冻结与启动/停止范围 | [feature-freeze.md](feature-freeze.md)、[m6-runbook.md](m6-runbook.md) |

[INFER] 本轮补上了主管能配置、负责人能接手、创建人能确认的协作闭环。它提供了同库多种效果、稳定事件幂等和当前权限复核的源码学习案例，不代表生产规模或高可用证明。

[UNKNOWN] 未验收跨主机高可用、外部通知、移动端完整矩阵、长期轮询负载、任意动态接收人、批量通知和多Action。它们不进入后续功能开发，本轮未重做大规模性能实验。
