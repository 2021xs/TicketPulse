# TicketPulse 启动、诊断及必要恢复

当前原生脚本面向macOS arm64，完整Linux/Docker路径未验收。Go 1.24+、Python 3；产品Web由Go内嵌，Node/Chrome仅用于浏览器验证。发行包版本固定并校验摘要。

## 新隔离演示

```bash
make build
make demo-packages
make demo-environment
make demo-verify
make demo-new
```

已有环境标记、未知端口占用或身份不匹配会拒绝初始化。`demo-new` 输出随机项目marker；只对本次输出执行：

```bash
python3 -B scripts/m6_project.py start --marker .local/m6-final/project-runs/<run>/marker.json
python3 -B scripts/m6_project.py status --marker .local/m6-final/project-runs/<run>/marker.json
python3 -B scripts/m6_project.py stop --marker .local/m6-final/project-runs/<run>/marker.json
```

默认Web为 http://127.0.0.1:18103；账号alice、it-agent、device-agent、supervisor为合成身份。随机密码只保存在本次`login.json`（0600），不投屏或提交。停止只针对marker记录且二进制摘要匹配的进程，保留数据和日志。不要对正在使用的`bin/`原地构建。

组件回环端口：MySQL33318、Kafka19114/controller19115、ES19212/transport19314、CK18135/native19013、Redis16381。原生目录归属、RSS、磁盘和发行包检查由脚本完成；预算不是生产容量建议。

## 自备组件与安装

私有复制[连接示例](../configs/sync.env.example)，设置0600后显式加载。API/worker不自动读取.env。新库安装schema/seed/login_seed、006/007/008；启用自动化时安装011，再用`ticketpulse-auto -mode=migrate`安装016/017并保留冻结。原生演示脚本执行完整流程。

已有库不得重导schema/seed。012–015及JetStream切换不再受支持，旧状态处理见[升级边界](upgrade.md)。009/010仅在需要独立恢复时安装。完整/最小表数见[数据模型](data-model.md)。

```bash
# 各终端加载自己的同一份私有配置。
bin/ticketpulse-sync -mode=capture -server-id=<本源唯一且大于1的ID>
bin/ticketpulse-sync -mode=consume
bin/ticketpulse-sync -mode=ck
bin/ticketpulse-auto -mode=run -quota-namespace=<同一数据集所有Auto共用>
bin/ticketpulse -listen=127.0.0.1:18103 -routing=configs/local.json
```

MySQL/Kafka/ES/CK/Redis先就绪，完成所需迁移，再等待CDC初始化后启动Auto。Redis只有令牌桶正式算法，namespace内配置不一致会拒绝，故障不自动降级。限流在业务事务之前，在途事务与Kafka分区并发是不同边界。

## 观察和输入恢复

`sync -mode=status/analytics-status`查看每分区进度、处置及水位；总Lag不能证明无洞或内容一致。`auto -mode=status/receipt/isolation`查看业务身份和回执。累积重试预算耗尽时worker停止，输入Offset保持未提交；排障后由操作者重启。

ES/CK隔离重放使用`sync -mode=replay -consumer=es|ck -partition=<p> -offset=<o>`；Auto使用`auto -mode=replay`。重放保持原输入字节和业务身份，新增投递位置不代表新增效果。未知发送结果先读持久状态，不把超时当成肯定未发布。

## 恢复损坏投影

1. 明确本源、Topic身份、目标名称及所有相关进程。冻结业务写入，保留精确freeze_id；停止并核对API、Auto和相关投影消费者，隔离人工SQL与不参与闸门的旧二进制。
2. CDC继续推进必要源标记。`rebuild -mode=migrate`安装009/010，创建新的恢复作业和新命名空间，运行Snapshot + Tail。原在线目标及组位点不修改。
3. 作业失败沿原job继续；目标被同名重建、源/Topic身份变化或Kafka重叠范围过期时明确拒绝，创建新的隔离恢复输入。未知旧worker仍活跃时不并行接管。
4. 完整`check`必须通过源barrier和内容/指标对账。记录job、目标UUID与各分区next_offset；单纯caught_up或总数相同不替代对账。
5. 操作者配置标准消费者/API指向已核验目标。原组提交位置必须在实际保留范围内且不能跳过恢复未覆盖区间。必要的Kafka组位点调整须在所有组成员退出后，按确切分区向量另行审阅；不要直接reset到latest。
6. 启动并核对实际配置、就绪、搜索授权/版本与统计，再用精确freeze_id显式恢复业务写入。配置变更时轮换私有游标密钥，使旧游标重新搜索。

```bash
bin/ticketpulse-control -mode=freeze -reason='本次明确的维护原因'
bin/ticketpulse-rebuild -mode=create -job=<新ID> -target=both -organization=1 -start=2026-11-01 -end=2026-11-04
bin/ticketpulse-rebuild -mode=run -job=<ID>
bin/ticketpulse-rebuild -mode=check -job=<ID>
bin/ticketpulse-control -mode=resume -freeze-id=<本次精确ID>
```

以`rebuild -h`为参数合同。人工终止恢复和组位点调整没有另建持久切换协议，不能宣称自动恢复、任意HA或无损热切换。旧完整协议保存在历史封存版本与私人归档中。
