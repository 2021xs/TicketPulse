# TicketPulse Final Polish：最终缺陷修复与封存交付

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

本轮增量Diff以[原始工作区快照](../artifacts/final-polish-20261206/baseline/source.tar.gz)为基准，不以HEAD计算本轮变更。[polish.diff](../artifacts/final-polish-20261206/polish.diff)和[文件变更清单](../artifacts/final-polish-20261206/changes.json)包含未跟踪的M6文件增量，HEAD至全部工作区Diff另存用于最终完整提交准备。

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

前后截图、对应DOM及逐步骤时间在[screenshots](../artifacts/final-polish-20261206/screenshots/)与[runtime/ui-steps.json](../artifacts/final-polish-20261206/runtime/ui-steps.json)。控制跨度包含工具与DOM采集，不是API延迟；没有把语义点击计为物理鼠标次数。部分初轮截图在首个polish构建采集，受影响编辑器、统计、记录与故障路径在最终构建重新核验。

## 4. 后端门禁与原始证据

| 范围 | 最终结果 | 原始入口 |
| --- | --- | --- |
| 默认/受管/重启/Bootstrap/迁移源 | 5顶层PASS，含真实A/B与CLI子案例，无FAIL | [cdc.json](../artifacts/final-polish-20261206/checks/cdc.json) |
| 受影响后端回归 | 23顶层PASS，无FAIL；版本/权限/原子通知/冻结/回执/因果/Kafka接续/重放/Gold兼容 | [regression.json](../artifacts/final-polish-20261206/checks/regression.json) |
| 当前产品包race | PASS，实际产品包范围，未误扫历史Go快照 | [final-race.log](../artifacts/final-polish-20261206/checks/final-race.log) |
| vet / module | PASS，全部产品包vet/公开依赖验证 | [final-vet.log](../artifacts/final-polish-20261206/checks/final-vet.log)、[module-verify.log](../artifacts/final-polish-20261206/checks/module-verify.log) |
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

[CODE/RUNTIME] 更新后的[source-manifest.json](../artifacts/final-polish-20261206/source-manifest.json)与[final-source.tar.gz](../artifacts/final-polish-20261206/final-source.tar.gz)封存完整公开工作区，包含原未提交M6实现。旧373项基线、历史实验和原报告不覆盖；[完整性记录](../artifacts/final-polish-20261206/final-integrity.json)记录非本轮文件哈希、资产stat、DDL数量、分支/HEAD和运行收尾。

建议由用户最终执行：先按最终manifest检查暂存范围，不包含artifacts/.local/bin/node_modules/凭据；把全部未提交M6及本轮修复作为一次完整本地提交，消息可用“feat: freeze TicketPulse M1–M6 with verified final polish”，再创建带说明的本地v1.0.0-final标签。不得只git commit -am遗漏未跟踪M6，也不得只归档HEAD。完整可审查命令方案在本包commit-plan.md，**本轮没有执行提交或标签**。

[RUNTIME] 本轮五个业务进程与单独B实例按marker/PID停止，数据/证据保留；共享M6组件及既有18106演示保留，不宣称整机全部端口关闭。之后只做源码/原理学习、故障复盘及面试准备，不开展新的产品调查、架构演进或性能治理。
