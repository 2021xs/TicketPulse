# TicketPulse 运行指南

完整交互演示的权威入口是 [M6 运行手册](m6-runbook.md)，包含五个业务进程、五种基础组件、合成种子和随机凭据。正式实现封存于 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)；仓库后续文档提交不移动此标签。

## 先构建源码

Go 1.24+。`make test` 与 `make vet` 使用 Makefile 声明的产品包范围，保留本地历史源码快照时也不会误扫实验资产。

```bash
go mod download
go mod verify
make test
make vet
make build
```

只在 `bin/` 未被运行进程使用时构建常规二进制；隔离项目脚本会编译到自己运行目录。API、同步、重建、控制和自动化分别为 `ticketpulse`、`ticketpulse-sync`、`ticketpulse-rebuild`、`ticketpulse-control`、`ticketpulse-auto`。

## 启动完整演示

当前脚本面向 macOS arm64；完整 Linux/Docker 路径尚未验收。组件版本、下载校验和默认回环端口见运行手册。

```bash
make m6-packages
make m6-environment
make m6-verify
python3 -B scripts/m6_project.py new
```

`new` 输出本次 marker 路径。使用该路径执行 `start`、`status` 和 `stop`，不自动选择其他实例：

```bash
python3 -B scripts/m6_project.py start --marker .local/m6-final/project-runs/<run>/marker.json
python3 -B scripts/m6_project.py status --marker .local/m6-final/project-runs/<run>/marker.json
# 本次默认 Web 地址为 http://127.0.0.1:18103。
python3 -B scripts/m6_project.py stop --marker .local/m6-final/project-runs/<run>/marker.json
```

登录账号为 alice、it-agent、device-agent、supervisor 等合成身份。随机密码保存在本次 marker 所属 `login.json`，私下读取；不提交、投屏或上传。组件停止与已有归属实例恢复另按运行手册操作，不删除现有数据或运行标记。

## 使用自己准备的组件

参考 [连接配置示例](../configs/sync.env.example) 和 [M6 运行手册](m6-runbook.md#正常运行与配置)。API/同步器不会自动读取 `.env`，各终端需显式加载同一份私有配置。状态库连接与实际复制连接必须指向同一个源；启动会核对源 UUID。

新库与已有库迁移规则不同，不在已有数据上重导 schema/seed。017 后全部能力安装47表，最小M6演示31表；可选投影控制能力的安装与启用是独立步骤，见[数据模型](final-data-model.md)。

仅需 M1 业务 API 时可只启用 MySQL；缺省 ES/CK 会按现有接口合同关闭对应能力。旧 DEMO-02 夹具不安装完整M6，仍只供原定向回归，不能作为当前全功能启动入口。
