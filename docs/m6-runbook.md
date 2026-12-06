# TicketPulse M6 部署、启动与恢复手册

本文给出最终功能范围的复现入口。M6 使用既有业务 Kafka Topic，新增 Auto 消费组与 Redis 共享额度；MySQL 仍是业务、规则配置、历史和执行回执的权威存储。全部命令只用于操作者明确拥有的隔离资源。

## 运行前提

[CODE] Go 1.24+，公开依赖由 go.mod/go.sum 固定；MySQL 开启 ROW/FULL Binlog。完整项目需要 MySQL、Kafka、Elasticsearch、ClickHouse、Redis。Node/Chrome/Playwright 仅用于浏览器验证，产品 Web 由 Go 嵌入提供。

[RUNTIME] 本机验证 MySQL 8.4.5、Kafka 4.4.0/Temurin 21、ES 8.17.5、CK 26.10.2.103、Redis 7.4.7。原生启动脚本面向 macOS arm64；Docker/Linux 完整部署、Redis Cluster、跨主机 HA 尚未验收。保留的旧发行包已经校验，空下载缓存的全部组件安装未在 M6 重跑。

先核对当前分支和文件。M6 工作分支为 feat/m6-final-automation；未提交改动也是本次交付的一部分，HEAD 仍为 b881aaf04b5d3964a6054ed6dac2e00055718e60。不要用 HEAD 的文件归档代替包含 M6 的工作区。

~~~bash
git status --short --branch
git rev-parse HEAD
go mod verify
make test
make vet
# 保留 artifacts 可能含历史 Go 快照；只扫描真实源码包。
go build ./cmd/... ./internal/... ./db ./web ./scripts/demo_launcher
~~~

运行中的二进制不可原地覆盖。M6 脚本编译到时间戳目录，保存 SHA-256。常规 make build 只在 bin/ 没有被运行进程使用时执行。

## 新隔离实例

[CODE] m6_environment.py 与 m6_redis.py 只选择 .local/m6-final 内归属明确的实例，不选用保留演示端口。新建时任何未知端口占用、已存在环境文件或缺失数据归属都使脚本停止。默认端口如下。

| 组件 | 回环端口 | 本机边界 |
| --- | --- | --- |
| MySQL | 33318 | 独立 socket、服务器 UUID、64 MiB buffer pool |
| Kafka | 19114；controller 19115 | 单节点 KRaft、三分区、复制 1、minISR 1 |
| ES | 19212；transport 19314 | 512 MiB JVM 堆，独立 data |
| CK | HTTP 18135；native 19013 | 4 GiB 内存跟踪上限，非 RSS 硬配额 |
| Redis | 16381 | 32 MiB、noeviction、不启用 RDB/AOF |
| API | 18103 | 由项目夹具占用，组件脚本不启动 API |

有限实验门禁为目录最多 4 GiB、剩余磁盘至少 10 GiB、所属进程合计 RSS 最多 5 GiB。ES 的低/高/flood 水位为剩余 10/9/8 GiB，让脚本先于高水位停止。该配置只适用于小型隔离夹具，不是生产容量建议。

~~~bash
# 下载和构建公开发行包；不启动服务。
make m6-packages
# 初次创建；已有 .local/m6-final/environment.json 时拒绝覆盖。
make m6-environment
make m6-verify

# 已有归属实例被停止后恢复；数据缺失时不会重新初始化。
python3 -B scripts/m6_environment.py resume
python3 -B scripts/m6_redis.py start
~~~

Redis 源码归档固定为公开 7.4.7 tag，SHA-256 为 3242fbfc54753f594990f89db5c9660c2732582422ff1e8d8237c93bb6b0fd6d。脚本先校验路径、链接和摘要，再以 make -j2 BUILD_TLS=no MALLOC=libc 构建。未实现另一个 Redis 客户端。

## 建立可交互项目

[CODE/RUNTIME] m6_project.py 在上述实例上新建随机业务库、独立 Topic/索引/CK 空间。它载入公开十工单 Gold、生成随机密码、构建五个正式二进制、安装 011/016/017、显式恢复本次安装冻结，然后发布示例规则。不会覆盖现有业务资源。

~~~bash
python3 -B scripts/m6_project.py new
# new 输出 marker 路径。将下面路径替换为本次输出；不自动选择其他 marker。
python3 -B scripts/m6_project.py start --marker .local/m6-final/project-runs/<run>/marker.json
python3 -B scripts/m6_project.py status --marker .local/m6-final/project-runs/<run>/marker.json
~~~

打开 http://127.0.0.1:18103。账号包括 alice、it-agent、device-agent、supervisor；本次随机密码仅在 marker 所属 login.json。连接环境仅在 environment.json，文件权限 0600，不能投屏、回显、提交或上传。

新演示默认示例为“创建分配、负责人变化通知当前负责人”，通知不增加版本；原自动评论与循环门禁保留，已有用户集合不自动替换。最终产品补全已提供 `/automation` 配置页、执行记录页和 `/notifications` 消息中心，主管可直接配置通知；正式演示见最终产品交付。

~~~bash
TICKETPULSE_M6_PROJECT_MARKER=.local/m6-final/project-runs/<run>/marker.json \
  npx playwright test -c tests/browser/m6-final.config.js

# 只停止该 marker 保存并经二进制摘要确认的五个业务进程。
python3 -B scripts/m6_project.py stop --marker .local/m6-final/project-runs/<run>/marker.json
# 最后停止本轮组件，保留全部数据、日志和历史证据。
python3 -B scripts/m6_redis.py stop
python3 -B scripts/m6_environment.py stop
~~~

## 已有库升级到 M6

[CODE] 新库基线只含 M1 业务结构及 History 来源列，仍需 006→007→008、011、016；009–015 按 M4 能力独立安装。已有库不能重导 schema/seed。016 的官方入口是 ticketpulse-auto -mode=migrate，不能只导入四张表后视为安装完成。

迁移前先停止并确认所有旧 API 写入进程，或保持持久业务冻结并逐一替换。安装器获得冻结、增加缺失的 History 列、建立四张 Auto 表、保存 legacy 上界与数据集身份，最后记录安装来源。DDL 不是可整体回滚事务；中途失败保留冻结，检查错误后继续官方安装。已经有因果历史但安装元数据丢失时禁止重装，必须恢复原配置/回执/数据集身份。

~~~bash
# 先显式加载 configs/sync.env.example 的私有副本；CLI 不自动加载 .env。
# AUTO_DSN 指向同一业务源；CONTROL_DSN 是已有维护连接。
bin/ticketpulse-control -mode=migrate
bin/ticketpulse-auto -mode=migrate
# 输出包括 exact freeze_id。替换全部 API 写入进程后才继续：
bin/ticketpulse-control -mode=resume -freeze-id=<exact-freeze-id>
~~~

配置发布属于正常业务写入，冻结期间会拒绝。迁移不自动启用规则。旧历史不被回写；数据集身份在安装时生成，丢失后不能重新生成来掩盖原执行身份。

## 正常运行与配置

[CODE] MySQL/Kafka/ES/CK/Redis 就绪 → 迁移 → CDC bootstrap 完成 → ES/CK/Auto → API。Auto 不负责创建 Topic 或初始化丢失的 Kafka 管道。它核对 Topic ID、分区数、CDC 源 UUID、已提交位点和日志保留范围。

~~~bash
# 不同终端加载同一私有环境；一个源只运行一个 CDC。
bin/ticketpulse-sync -mode=capture -server-id=16006
bin/ticketpulse-sync -mode=consume
bin/ticketpulse-sync -mode=ck
bin/ticketpulse-auto -mode=run -quota-namespace=<same-for-all-auto-instances>
bin/ticketpulse -listen=<private-listen> -routing=configs/local.json

# 初次公开合成种子示例：真实部署替换主管及人员 ID。
bin/ticketpulse-auto -mode=configure -user=5 -config=configs/automation.example.json
bin/ticketpulse-auto -mode=show -organization=1
bin/ticketpulse-auto -mode=receipt -organization=1 -ticket=<id> -version=<input-version>
bin/ticketpulse-auto -mode=status
~~~

后续配置带 expected_revision，与当前修订不一致返回冲突。客户端规则只能提供业务字段；operator_id 和 generation 由服务器生成，编辑时不可把 GET 的完整规则直接 PUT。普通编辑使用原 Rule ID；停用/删除/重新启用则取消旧代次。模块停用取消之前的集合修订，重新启用不会复活旧输入。

| 参数 | 默认/上限 | 影响 |
| --- | --- | --- |
| limiter | token；gcra/local/none 可选 | 正式默认 Redis token，其他作为受控对照 |
| global-rate / global-burst | 20 / 10 | 所有实例共享加权额度 |
| org-rate / org-burst | 10 / 5 | 每组织独立额度，受到全局额度约束 |
| max-depth | 8；1–16 | 无重复节点也有最大链路长度 |
| max-cause-bytes | 2048；512–4096 | 输入和追加后因果载荷上限 |
| inflight | 2；1–16 | 本地业务事务并发上限 |
| retry-budget | 30 秒；1 秒–5 分钟 | 单输入累计暂时失败预算，耗尽停止且不提交 Offset |

每个输入最多一个效果固定为 1，不能用参数扩为多 Action。Redis 每次申请有 250ms Context、最多 4 个活动连接；脚本配置签名包含算法/速率/突发值，同命名空间不允许不同配置并存。算法切换需要停止所有旧实例、等待旧额度状态过期再以同一配置启动；更换命名空间会重置额度，不是无损切换。

## 异常恢复

[CODE] 暂时错误不保存终态回执、不提交未完成输入 Offset；只暂停其分区并退避。重试预算耗尽后 Auto 进程退出，先排查 MySQL/Redis/维护冻结，再由操作者显式重启。不设置自动无限重启来绕过预算。Kafka retention 保持无限时间/容量的演示配置，磁盘仍是硬限制；若日志起点越过已提交位点，启动失败，不从当前头部“恢复”。

[CODE] 业务效果和回执已提交而响应丢失时，重读原执行键；回执存在且输入摘要一致就返回原终态。没有回执且结果尚不明确时留在原 Offset。不能删回执、换 Rule ID 或把 Offset 当幂等身份来恢复。

非法因果输入会隔离并在持久保存后确认 Offset。已知 Auto 来源但原因果缺失不得重置根。隔离 CLI 不回显原正文：

~~~bash
bin/ticketpulse-auto -mode=isolation -partition=<p> -offset=<original-offset>
# 修复对应解析/合同缺陷后，按原正文再投递。正文仍非法则再次隔离。
bin/ticketpulse-auto -mode=replay -partition=<p> -offset=<original-offset>
~~~

重放不允许编辑消息因果，也不把 snapshot 转为 live。发布成功而审计失败时 CLI 明确报告不确定；再次重放可能产生重复消息，业务回执仍保证副作用不重复。原隔离记录永久保留，当前没有自动清理/人工改终态的接口。

[INFER] 对于 stale_input、rule_cancelled、无效目标等已保存终态，当前合同不做“修好再强制执行旧输入”。需要新的合法用户操作产生新根。这样避免以人工恢复覆盖用户已完成修改。

## 验证入口与停止条件

~~~bash
make integration-auto   # 规则/因果算法、真实 MySQL/Kafka/Redis、进程故障
make m6-switch          # 原 A→B→A 与启用 Auto 的独立往返
make m6-experiment      # 每组固定12根、三组、无峰值压测
make m6-static          # 真实源码 race、vet、依赖及 Python
# 只读复核某份已保存成本，完整计入闲置池打开的连接：
python3 -B scripts/m6_cost_audit.py artifacts/m6-final/runs/<run>/ticketpulse_m6_evidence_dir/TestM6FinalBoundedFullChain/token-bounded-fullchain.json
~~~

实验无需全部重复。一次功能故障修复只重跑受影响门禁；不因小样本波动追加大规模优化。普通集成夹具只清理本次新建随机逻辑资源，历史保留目录及项目交互数据不会删除。

## 最终产品补全的安装与复现

[CODE] 当前ticketpulse-auto的migrate模式先复验/安装016，再显式安装017；两者保留维护冻结。已部署016的实例也使用当前二进制执行migrate，不能重跑schema.sql。替换全部API和Auto写入/解释进程，读回准确freeze_id后显式恢复。旧Auto不支持semantics=2，不能与新解释器长期混用；旧semantics=1集合由新解释器兼容读取。

[RUNTIME] 本轮新建独立随机schema和不可变二进制，API使用18106，已有18103未被接管。最终演示数据、配置、通知和回执保留，所属五个业务进程已定向停止。共享组件保留，不把产品功能冻结误当永久数据库写入冻结。

~~~bash
# 只恢复这份已验证的本机演示资源，命令先校验所属数据与二进制摘要。
python3 scripts/m6_project.py start --marker .local/m6-final/project-runs/20261205T154933.783605Z/marker.json
python3 scripts/m6_project.py status --marker .local/m6-final/project-runs/20261205T154933.783605Z/marker.json
python3 scripts/m6_project.py stop --marker .local/m6-final/project-runs/20261205T154933.783605Z/marker.json
~~~

登录仍复用本人本机演示凭据文件，不把密码复制到文档。页面规则管理要求主管，消息中心只显示本人通知。上述marker和大型证据为本机保留资产，纯源码checkout不包含；另建可丢弃资源时使用 `m6_project.py new --api-port 18106`。源码学习无需重跑浏览器脚本，因为脚本会配置并修改自己的演示数据。

[CODE] API就绪现在使用有限轮询，冷启动没有就绪时不会用单次连接失败代替最终结果。完整UI配置、A/B/C步骤、权限与故障证据见 [m6-product-delivery.md](m6-product-delivery.md)。本轮没有新增部署平台或大规模实验。


## Final Polish源身份与角色入口

每次capture启动、重启及migrate-kafka都需要实际CDC_ADDR/USER/PASSWORD，与状态源UUID一致后才Bootstrap/存CP/发布快照。迁移也不能仅提供状态DSN；SourceMismatch需修正已确认归属的连接后显式重启，不能跳到其他源。一次预检不提供运行中任意端点切换fencing。新演示marker保存独立capture_server_id，旧实例仍保留原ID。

登录默认：提单人本人列表、工程师待我处理、主管运营分析；合法深链接保留。对照流程及本轮双源/浏览器证据见[最终打磨交付](final-polish-delivery.md)。FinalPolish测试脚本只复用归属M6实例并单独创建MySQL33319，始终使用新随机库与时间戳证据，不连接/清理旧演示。
