# TicketPulse真实产品体验报告

> **历史审计的公开副本（2026-12-06，Final Polish 之前）。** 下文的373项清单、未提交状态、UX01–UX08及SRC01结论保留审计当时事实；当前382项正式版本已封存为 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)。后续修复及真实验收见 [Final Polish](../final-polish/Final-Polish-Delivery.md)。公开副本只脱敏和修复链接，未删除负面实验、UNKNOWN或架构限制。历史源码行号保留在文字中；源码链接定位封存文件，行号可能因后续修复变化。原始日志、运行数据、源码压缩包及大规模实验资产均 [留在本地](../../evidence/index.md#final-review)，不作为公开下载承诺。

本轮独立审计，2026-12-06；源码/环境基线见综合报告。

## 3. 真实产品体验

### 3.1 环境与操作记录口径

RUNTIME：新建随机库`ticketpulse_test_m6_ISOLATED`，使用空闲`127.0.0.1:18103`。专属Topic、ES索引、CK空间和Redis命名空间由原项目脚本创建。MySQL/Kafka/ES/CK/Redis物理进程复用本项目已有明确归属实例，所以这是**逻辑隔离的功能体验环境，不是物理独占性能环境**。18106上已有PID[已脱敏]从未被接管或停止。

五个业务进程为API、CDC、ES消费者、CK消费者和Auto。二进制位于本次随机运行目录，并在marker保存SHA-256；数据保留，五个所属进程已按marker和PID退出。参见[运行归属](../../evidence/index.md#final-review)、[停止证明](../../evidence/index.md#final-review)。演示随机密码仅保存在忽略的私有登录文件，不进入截图、报告或证据包。

本轮保存57张真实完整页面JPEG及对应DOM文本。截图来自真实Chrome当前页面，不含生成式图片；默认窗口宽1701 CSS像素，未设置viewport覆盖。操作记录有114条步骤，108次已记录按钮/链接触发，另有3次手动执行的控制点击：慢网刷新、第二标签停用、第一次打开删除确认。**这是111次语义控制触发，不是111次物理鼠标点击。** 文本填写和原生下拉通过浏览器语义API完成，物理点击数为UNKNOWN；不能假称手工鼠标测得。

步骤耗时记录了浏览器调用至取得DOM观察的墙钟跨度，中位661ms、P95约1371ms、最大2323ms，包含控制工具与观察开销，不是API时延。一次正常进入搜索的网络证据中，搜索请求到网络完成约15.4ms，候选选项约10.5ms，通知约11.5ms；仅三次本机GET，不是延迟基准。加载测试单标签人为增加5000ms网络延迟，离线测试随后恢复，均不是实际后端故障。详见[操作记录（公开表）](role-experience.md)、[正常网络元数据](../../evidence/index.md#final-review)、[截图索引](screenshots.md)。

### 3.2 普通用户：提出问题、跟进和确认

| 任务 | 实际步骤/控制触发 | 观察与截图 |
| --- | --- | --- |
| 首次登录 | 填账号/密码，登录1次 | 页面列出演示账号与密码来源；本项目没有注册/重置密码。截图01、02 |
| 创建网络工单 | 创建1次，填标题/描述、选高优先级，提交1次 | 4项业务输入，受理团队自动确定；字符范围与提交后行为有解释。截图03、04 |
| 查看自动分配 | 刷新1次 | 初始v1无负责人；刷新后v3，出现自动分配与自动评论。没有精确轮询首次完成时间。截图05 |
| 补充信息 | 填评论，发送1次 | 评论进历史、版本v4；内容可见范围有提示。 |
| 列表分页 | 返回列表1次，下一页1次 | 总数11、每页10；第2页1条；页码、边界禁用正确。截图06、07 |
| 搜索与空结果 | 搜索入口1次、两次关键词搜索 | “会议室”找到1条；不存在关键词给出调整筛选/同步延迟提示。截图08–10 |
| 消息与确认 | 消息入口1次、通知链接1次、重开1次 | 第一次解决v6收到1条通知；点击变已读，详情仍v6；重开为v7处理中，原负责人保留。截图28–31 |
| 再解决后关闭 | 登录后消息入口1次、链接1次、确认关闭1次 | 第二次解决v8，再通知；关闭v9，首次解决时间仍是第一次，重开次数1。截图32、33 |
| 管理权限解释 | 直接进入已知管理地址 | 明示“仅主管可以管理本组织自动化规则”，提供返回入口。截图34 |

INFER：提单和确认主线可以从页面文字独立理解。详情的操作区在右侧，长历史、解决说明和评论同时展示，读者能追溯变化。但“待确认后由谁做什么”没有作为显著下一步提示，工程师解决后只有“当前没有可执行的状态操作”；普通用户首页保留无用任务入口，会让第一次使用者误以为有多种工作职责。

![创建工单的字段和下一步说明](screenshots/03-create-form.jpg)

![创建人收到解决通知](screenshots/29-resolution-notification.jpg)

### 3.3 工程师：找到任务、认领和处理

| 任务 | 实际步骤/控制触发 | 观察与截图 |
| --- | --- | --- |
| 找自动分配任务 | 登录1次，分配给我的1次，工单1次 | 首页默认空“我提交的”，分配卡片5张，其中含已关闭与待确认；缺少快捷“我的未完成”。截图12–14 |
| 开始与解决 | 开始1次，提交解决表单1次，填说明，确认1次 | 状态由待处理→处理中→待确认，v4→v5→v6；解决说明和历史一致。截图15、26、27 |
| 处理重开 | 分配列表1次、工单1次、解决表单1次、确认1次 | 重开恢复处理中，可再次解决；无需再次开始处理。截图32 |
| 人工认领 | 团队待处理1次、工单1次、认领1次 | 账号类别工单没有创建自动分配；原队列显示1张，认领后v2。截图35–37 |
| 认领后立即开始 | 开始1次失败，刷新1次，再开始1次 | 自动交接评论已写v3，页面仍v2；409提示保留输入；第二次开始成功v4。多出2次触发。截图38 |
| 跨团队接手 | 设备工程师登录、团队队列、工单、认领、开始、解决表单、确认 | 转派后回待处理且负责人清空；设备工程师从v5到v8，创建人关闭v9。截图44、45 |
| 旧团队权限 | 原工程师访问原链接 | 明示权限已失效、可能已转派，提供重新加载与返回工作台。没有展示原详情。截图43 |

INFER：领域动作安排合理，认领与开始分别表达“负责人确定”和“实际处理”；这不是必须合并的功能缺失。真正问题是首页任务焦点和Auto评论竞争。自动评论内容“负责人已变化，请在工单中确认处理进度”没有带来新的排障信息，却产生版本、历史、投影和一次人工冲突。它有机制演示价值，业务价值有限。不能只把自动化描述成减少人工操作。

![工程师认领后遇到自动评论版本竞争](screenshots/38-start-after-auto-comment.jpg)

### 3.4 主管：理解团队、配置规则和干预流转

| 任务 | 实际步骤/控制触发 | 观察与截图 |
| --- | --- | --- |
| 理解当前工作量 | 登录、运营分析入口；修改日期并应用1次 | 默认本周1新增/0首次解决/6当前积压；历史窗口10新增/6首次解决/平均16小时50分，当前积压仍6。截图16–18 |
| 查看IT当前积压 | 明细1次 | 两条结果，与该时点团队积压2相符；跳转搜索而不是直接业务列表，有延迟说明。截图19 |
| 配置通知 | 规则入口、新建、填写名称/描述/事件/类别/标题/正文、保存 | 条件“且”、最高优先级、单动作明确；默认通知接收创建人。截图20–23 |
| 启停 | 停用1次、启用1次 | 状态与按钮变化；按配置版本记录，不自动解释为历史待执行已重新排队。截图24 |
| 并发编辑 | 主标签草稿，第二标签停用其他规则，再保存 | 保存冲突、按钮禁用、草稿保留；读取最新后展示原/最新规则，取消仍保留草稿。截图49、50 |
| 跨团队干预 | 搜索入口、搜索、详情、跨团队表单、确认 | 需选有效目标和原因；IT→设备、处理中→待处理、负责人清空、历史可解释。截图39、40 |
| 执行结果 | 执行记录入口与筛选 | 通知明确“工单版本保持6/8”；回环显示重复规则防循环；无命中不写记录，页面有说明。截图41、42、51 |
| 删除与验证 | 删除按钮、确认按钮；非法变量保存 | 删除旧代次取消、历史仍保留；非法变量错误明确但没有指出具体字段/变量。截图53、54、56、57 |

INFER：规则的纵向“当/如果/那么”可读，卡片摘要可比较。首次配置仍需理解“集合、级联、旧代次、因果根、版本”，这些是准确的工程语义，却不是主管日常语言。编辑器追加在列表下方，长页面滚动增加上下文切换；没有通知预览、规则冲突预检或按名称筛选执行记录。规则ID/工单ID筛选难以让普通主管直接定位问题，路径卡片则有解释作用。

![真实规则列表](screenshots/20-rule-list.jpg)

![真实防循环执行解释](screenshots/51-cycle-terminal-record.jpg)

### 3.5 空态、加载、异常和视觉

RUNTIME：空列表、空搜索、空消息、空执行记录均有解释；分页在只有一页或末页时正确禁用。受控慢网络时页面显示“正在搜索…”，离线后显示“暂时无法连接服务，请稍后重试”与重试入口，恢复后真实结果返回。原有事务版本冲突和配置冲突没有被当作成功。截图46–48覆盖受控加载/异常/恢复。

INFER：页面使用一致的浅色背景、白色面板、紫色主操作和状态徽章；工单标题优先于工单号，负责人有名字，历史写出变化。这些具体设计降低了扫读成本。弱项是灰色小字较多、长详情没有历史分页、表单在右侧或列表底部导致滚动、原生多选需要理解键盘修饰操作。没有测量对比度或完整键盘/屏幕阅读器流程，不宣布无障碍通过；没有移动端、Safari/Firefox或完整分辨率矩阵。

主管统计栏把同步队列的“积压0/待确认0”与业务“当前待处理积压6”放在同页。虽然实现不是算错，这种同词不同义需要显式命名，否则用户会误读。详情从搜索进入后“返回列表”回工作台而非原搜索条件，也会损失调查上下文。

## 4. 产品完整性及缺陷分级

### 4.1 四个视角的独立判断

| 视角 | 判断（INFER） | 最关键理由 |
| --- | --- | --- |
| 真实用户 | 能提问题、看到负责人、沟通和确认；主动跟进体验强于被动提醒 | 两次解决通知可用，但自动分配示例仅评论，无自动默认提醒；通知需要规则配置且只在站内 |
| 产品经理 | 有限闭环完成度高；角色体验和运营配置仍像演示产品 | 默认首页不匹配角色，主管负载只有团队数量，缺少工程师层面的待办与负载区分 |
| 后端架构师 | 事务/身份/重放边界认真，全局成本和部署复杂度偏高 | 47张完整安装表、5个中间件、多个进程；部分为恢复协议与旧兼容资产，不能用职责清楚替代必要性论证 |
| 大厂实习/校招面试官 | 有三条可深问主线，前提是候选人能写出关键事务和故障时间线 | 会解释不确定提交、旧配置、Offset向量和失败实验可加分；只报技术栈则复杂度成为反证 |

### 4.2 三种产品定位

| 定位 | 可用性裁决 | 具体场景与缺口 |
| --- | --- | --- |
| 个人学习项目 | 完成度高，建议冻结；主观约8/10 | 真实UI、状态机、事务、消息、搜索、分析和恢复可串联，不是纯API拼装；技术学习材料充足 |
| 小团队内部产品 | 有技术负责人维护、预置账户、受控网络条件下可以试用；主观约6/10 | 内部IT/设备支持的提单→受理→确认可用。入职账户、密码重置、日常部署、备份与保留策略需人工；不适合无人维护直接交付 |
| 成熟商业产品 | 当前不具备该定位；主观约3/10，评分不用于制造开发需求 | 账户/组织管理、附件、SLA、外部通知、集成、批量处理、报表治理、容量/HA、升级兼容、长期运营与安全运营缺少完整证据 |

缺少附件、SLA和外部通知属于未承诺功能，不以成熟产品的所有能力要求本项目继续开发。上线身份与部署前提则属于可用性边界，必须如实说明。

### 4.3 发现清单

P1表示阻断指定使用承诺；P2影响主任务效率或理解；P3轻度体验/文档问题。以下记录不授权自动修复。

| 编号/等级 | 类型 | 原始事实与影响 | 证据/冻结处置 |
| --- | --- | --- | --- |
| UX01/P2 | 交互 | 工程师/主管默认本人提单页，已有任务仍显示空态 | 截图12、16；记录，不改首页 |
| UX02/P2 | 交互 | 分配列表含已关闭/待确认，不能直接聚焦未完成任务；普通用户仍见无效任务入口 | 截图02、13；可用但检索成本高 |
| UX03/P2 | 全局交互成本 | 自动交接评论推进版本，人工开始被409拒绝；旧成功提示和新失败提示共存 | 截图38、v2/v3历史；保留为真实代价 |
| UX04/P2 | 信息语义 | 同步栏“积压/待确认”易被误读为业务指标 | 截图17、18；没有证据表明业务统计算错 |
| UX05/P2 | 交互 | 从搜索详情返回工作台，调查条件丢失；主管首页缺少全部团队进行中列表 | 截图39中的返回地址；限制调查效率 |
| UX06/P2 | 交互 | 规则编辑器长、无通知预览；执行筛选使用ID而非名称/工单号 | 截图21、22、41；已能完成任务 |
| UX07/P3 | 交互 | 读取最新配置后，外围卡片仍可显示旧状态，须返回规则列表刷新 | 截图50及操作95–98；CAS仍阻止旧写覆盖 |
| UX08/P3 | 异常解释 | 非法模板报接收人/标题/正文整体错误，未定位具体变量 | 截图54；输入未被保存 |
| CAP01/P1（限定承诺） | 范围/性能 | 1%授权分布普通page20可能触发2000候选预算，不能完整遍历 | M5-04原始正确性文件；“任意分布完整分页”BLOCKED |
| OPS01/P1（限定承诺） | 部署/运营 | 全套Linux/Docker/空缓存复现与跨故障域未验收；Compose只含MySQL | 源码Compose、运行手册；“直接商业交付”BLOCKED |
| OPS02/P2 | 保留/运营 | 旧规则、回执、历史、日志必须保留，无自动清理合同；长期增长未知 | DDL/重放校验；不推断已经丢数据 |
| SRC01/P1（限定错误配置） | 正确性防护 | 默认capture仅在受管Check非空时核对实际TCP源UUID；状态DSN/CDC_ADDR错配防护不完整，静默异源结果未复现 | CODE条件见11.1；默认路径普遍错配拒绝能力BLOCKED |
| DOC01/P3 | 文档 | final-data-model开头仍说完整安装46表；017后实际47表，本轮最小安装31表 | DDL逐表统计；原文不修改，报告更正 |

UNKNOWN：账户暴力破解的实际攻击结果、移动端可用性、真实团队并发、长期轮询负载、通知大量分页、所有异常恢复的首次用户独立完成能力。本轮只有有限功能观察，不能从未发生错误推导“无缺陷”。


# 全量真实Chrome页面截图

RUNTIME：57张完整页面JPEG，宽1701 CSS像素、默认窗口；长页高度不同，未经内容替换。截图46/47为本标签受控慢网/离线，其后恢复；不是后端性能实验。53为删除确认，56才是删除完成。55为删除前配置状态。

| 编号/截图 | 页面地址 | 采集时间UTC |
| --- | --- | --- |
| [01-login](screenshots/01-login.jpg) | `http://127.0.0.1:18103/login` | 2026-12-05T17:06:29.374Z |
| [02-requester-home](screenshots/02-requester-home.jpg) | `http://127.0.0.1:18103/workspace` | 2026-12-05T17:06:42.141Z |
| [03-create-form](screenshots/03-create-form.jpg) | `http://127.0.0.1:18103/tickets/new` | 2026-12-05T17:06:44.955Z |
| [04-created-detail](screenshots/04-created-detail.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:06:54.668Z |
| [05-auto-assigned-detail](screenshots/05-auto-assigned-detail.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:07:06.298Z |
| [06-requester-list-pagination](screenshots/06-requester-list-pagination.jpg) | `http://127.0.0.1:18103/workspace?view=created_by_me&page=1` | 2026-12-05T17:07:08.207Z |
| [07-requester-page2](screenshots/07-requester-page2.jpg) | `http://127.0.0.1:18103/workspace?view=created_by_me&page=2` | 2026-12-05T17:07:08.949Z |
| [08-search-initial](screenshots/08-search-initial.jpg) | `http://127.0.0.1:18103/search` | 2026-12-05T17:07:18.210Z |
| [09-search-result](screenshots/09-search-result.jpg) | `http://127.0.0.1:18103/search?q=%E4%BC%9A%E8%AE%AE%E5%AE%A4&sort=updated_at&order=desc&page_size=20` | 2026-12-05T17:07:29.038Z |
| [10-search-empty](screenshots/10-search-empty.jpg) | `http://127.0.0.1:18103/search?q=%E4%B8%8D%E5%AD%98%E5%9C%A8%E7%9A%84%E5%90%88%E6%88%90%E5%B7%A5%E5%8D%95xyz987&sort=updated_at&order=desc&page_size=20` | 2026-12-05T17:07:29.783Z |
| [11-inbox-empty](screenshots/11-inbox-empty.jpg) | `http://127.0.0.1:18103/notifications` | 2026-12-05T17:07:30.580Z |
| [12-engineer-home](screenshots/12-engineer-home.jpg) | `http://127.0.0.1:18103/workspace` | 2026-12-05T17:07:32.039Z |
| [13-engineer-assigned](screenshots/13-engineer-assigned.jpg) | `http://127.0.0.1:18103/workspace?view=assigned_to_me` | 2026-12-05T17:07:43.492Z |
| [14-engineer-detail](screenshots/14-engineer-detail.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:07:44.385Z |
| [15-start-processing](screenshots/15-start-processing.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:07:54.397Z |
| [16-supervisor-home](screenshots/16-supervisor-home.jpg) | `http://127.0.0.1:18103/workspace` | 2026-12-05T17:08:05.387Z |
| [17-analytics-default](screenshots/17-analytics-default.jpg) | `http://127.0.0.1:18103/analytics` | 2026-12-05T17:08:18.305Z |
| [18-analytics-historical](screenshots/18-analytics-historical.jpg) | `http://127.0.0.1:18103/analytics?start=2026-11-01&end=2026-11-04` | 2026-12-05T17:08:30.063Z |
| [19-analytics-drilldown](screenshots/19-analytics-drilldown.jpg) | `http://127.0.0.1:18103/search?current_team_id=10&order=desc&sort=updated_at&status=pending&status=in_progress` | 2026-12-05T17:08:31.204Z |
| [20-rule-list](screenshots/20-rule-list.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:08:32.094Z |
| [21-rule-editor-initial](screenshots/21-rule-editor-initial.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:08:45.293Z |
| [22-notification-rule-filled](screenshots/22-notification-rule-filled.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:09:01.468Z |
| [23-notification-rule-saved](screenshots/23-notification-rule-saved.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:09:02.684Z |
| [24-rule-disabled](screenshots/24-rule-disabled.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:09:04.218Z |
| [25-execution-records](screenshots/25-execution-records.jpg) | `http://127.0.0.1:18103/automation/records` | 2026-12-05T17:09:05.687Z |
| [26-resolution-form](screenshots/26-resolution-form.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:09:23.228Z |
| [27-awaiting-confirmation](screenshots/27-awaiting-confirmation.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:09:37.367Z |
| [28-requester-unread-badge](screenshots/28-requester-unread-badge.jpg) | `http://127.0.0.1:18103/workspace` | 2026-12-05T17:09:39.878Z |
| [29-resolution-notification](screenshots/29-resolution-notification.jpg) | `http://127.0.0.1:18103/notifications` | 2026-12-05T17:09:40.868Z |
| [30-requester-confirm-or-reopen](screenshots/30-requester-confirm-or-reopen.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:09:59.964Z |
| [31-reopened](screenshots/31-reopened.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:10:01.123Z |
| [32-resolved-again](screenshots/32-resolved-again.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:10:05.924Z |
| [33-closed-complete](screenshots/33-closed-complete.jpg) | `http://127.0.0.1:18103/tickets/100` | 2026-12-05T17:10:22.886Z |
| [34-requester-permission](screenshots/34-requester-permission.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:10:24.293Z |
| [35-manual-claim-created](screenshots/35-manual-claim-created.jpg) | `http://127.0.0.1:18103/tickets/101` | 2026-12-05T17:10:46.532Z |
| [36-team-pending](screenshots/36-team-pending.jpg) | `http://127.0.0.1:18103/workspace?view=team_pending` | 2026-12-05T17:10:48.721Z |
| [37-claimed](screenshots/37-claimed.jpg) | `http://127.0.0.1:18103/tickets/101` | 2026-12-05T17:10:50.231Z |
| [38-start-after-auto-comment](screenshots/38-start-after-auto-comment.jpg) | `http://127.0.0.1:18103/tickets/101` | 2026-12-05T17:11:03.111Z |
| [39-supervisor-transfer-form](screenshots/39-supervisor-transfer-form.jpg) | `http://127.0.0.1:18103/tickets/101` | 2026-12-05T17:11:20.722Z |
| [40-transferred-team](screenshots/40-transferred-team.jpg) | `http://127.0.0.1:18103/tickets/101` | 2026-12-05T17:11:38.311Z |
| [41-execution-notification-result](screenshots/41-execution-notification-result.jpg) | `http://127.0.0.1:18103/automation/records` | 2026-12-05T17:11:39.629Z |
| [42-execution-empty](screenshots/42-execution-empty.jpg) | `http://127.0.0.1:18103/automation/records?ticket_id=999999` | 2026-12-05T17:11:40.327Z |
| [43-former-team-forbidden](screenshots/43-former-team-forbidden.jpg) | `http://127.0.0.1:18103/tickets/101` | 2026-12-05T17:11:42.668Z |
| [44-device-engineer-resolved](screenshots/44-device-engineer-resolved.jpg) | `http://127.0.0.1:18103/tickets/101` | 2026-12-05T17:12:08.960Z |
| [45-second-flow-closed](screenshots/45-second-flow-closed.jpg) | `http://127.0.0.1:18103/tickets/101` | 2026-12-05T17:12:12.524Z |
| [46-controlled-loading](screenshots/46-controlled-loading.jpg) | `http://127.0.0.1:18103/search` | 2026-12-05T17:12:36.478Z |
| [47-controlled-network-error](screenshots/47-controlled-network-error.jpg) | `http://127.0.0.1:18103/search` | 2026-12-05T17:12:53.914Z |
| [48-network-restored](screenshots/48-network-restored.jpg) | `http://127.0.0.1:18103/search` | 2026-12-05T17:13:08.390Z |
| [49-config-conflict](screenshots/49-config-conflict.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:13:39.385Z |
| [50-config-diff-review](screenshots/50-config-diff-review.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:14:01.042Z |
| [51-cycle-terminal-record](screenshots/51-cycle-terminal-record.jpg) | `http://127.0.0.1:18103/automation/records?rule_id=4` | 2026-12-05T17:14:49.368Z |
| [52-cycle-rule-disabled](screenshots/52-cycle-rule-disabled.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:15:09.496Z |
| [53-rule-delete-confirmation](screenshots/53-rule-delete-confirmation.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:15:26.387Z |
| [54-rule-validation-error](screenshots/54-rule-validation-error.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:15:28.133Z |
| [55-final-rules](screenshots/55-final-rules.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:15:29.903Z |
| [56-rule-deleted-final](screenshots/56-rule-deleted-final.jpg) | `http://127.0.0.1:18103/automation` | 2026-12-05T17:15:55.102Z |
| [57-final-records](screenshots/57-final-records.jpg) | `http://127.0.0.1:18103/automation/records` | 2026-12-05T17:15:56.332Z |
