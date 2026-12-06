# 验证与证据范围

## 常规工程入口

```bash
go test ./...
go test -race ./...
go vet ./...
go mod verify
make build
node --test tests/browser/experience.test.js
```

历史Go快照、对照算法及阶段runner已移出仓库；上述Go入口不再依靠产品包排除列表。业务、DDL、前端、依赖与必要恢复均在正式树中。

## 真实组件

准备[归属明确的原生环境](runbook.md)，然后：

```bash
python3 -B scripts/verify.py business
python3 -B scripts/verify.py regression
python3 -B scripts/verify.py cdc
python3 -B scripts/verify.py redis
# 仅结束本次测试工具确认归属的额外MySQL B；保留数据。
python3 -B scripts/verify.py stop-b
```

business覆盖真实MySQL状态机、创建幂等、并发版本/权限、事务回滚、Cookie/CSRF与迁移保持；regression覆盖Auto冻结/原子回执/因果、通知、Kafka/ES/CK、独立恢复和退役状态。CDC连接两个不同UUID的真实MySQL，拒绝实际错源，验证Checkpoint/消息不推进。Redis测试仅操作自己的共享namespace，不重启现有物理实例。

原始输出与凭据只放私有运行目录。测试创建自己的随机库/Topic/索引/CK空间，不连接或删除用户数据；实际身份、预算和端点检查失败就停止。历史OOM/Redis物理重启及大型性能实验独立归档，不在共享实例默认验证中执行。

## 当前真实页面

本次以CUA控制内置浏览器，对新的隔离运行构建完成32个观察点：三角色默认、两工单完整闭环、通知预览/保存/执行、真实并发版本拒绝及原草稿、关键词查询、真实第2页游标返回、当前权限拒绝、因果回环终止及冻结历史解释。原始DOM和截图本地保留；6张代表页面见[图片目录](images/provenance.json)。这不是原自动化浏览器脚本的执行结果，也不是生产用户研究。

已有m6-final/product浏览器用例继续保留：

```bash
npm ci
TICKETPULSE_M6_PROJECT_MARKER=.local/m6-final/project-runs/<run>/marker.json \
  npx playwright test -c tests/browser/m6-final.config.js
```

用新建、归属明确且满足用例初始状态的项目，不把已有演示重置。m6-product旧循环文案断言已按真实页面修正；未将该脚本未运行写成通过。样式/产品交互主体没有重设计。

## 断言与已知边界

- 幂等与不确定提交通过真实MySQL、原回执和Kafka重放复验；单测数量不是可靠性证明。
- 新最小24表、含恢复28表由information_schema验证。旧31表演示仍保留；没有自动DROP。
- 真实KILL作业持锁连接后第二worker完成原输入，旧worker被拒绝，不能回退进度或覆盖COMPLETED。
- 历史注册日志、无关/未完成Kafka CP与受限GROUP_CONCAT会有定向负例；不把“表不存在”扩张为任意损坏旧库自动可恢复。
- 生产HA、任意端点变化、长期公平、完整Linux/Docker、整体移动端/无障碍与Slim前后性能收益仍UNKNOWN。
