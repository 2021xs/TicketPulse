# CDC实际源身份校验与退役边界

## 原始问题

[CODE（历史）] Final Review发现：VerifySource会核对状态连接的UUID/ROW/FULL/日志保留，但实际TCP复制端点探测依赖可选managed.Check。默认Check为空时可能缺少实际CDC_ADDR与状态源的一致性检查。没有证明真实异源污染发生。

Final Polish已将实际端点校验与投影控制解耦。本次删除受管模式时保留这一合同；不把模式删除当作可以省略身份校验。

## 当前调用链

```text
拒绝已初始化退役状态 → 单源捕获锁 → 读取原Kafka Checkpoint
  → 没有CP时仅内存读取CurrentPosition(状态源)
  → VerifySource：状态源UUID/ROW/FULL/日志 + 实际TCP端点UUID
  → 同源后才Bootstrap/快照/保存CP
  → 建立复制连接 → 已提交事务发布确认 → 推进CP
```

[CODE] SQL探测及复制使用同一个CDC_ADDR/USER/PASSWORD，目前均为明文TCP；探测连接有3秒期限。实际UUID不一致返回CDC_SOURCE_MISMATCH并终止监督器。新源失败不建立Checkpoint、不发布业务快照；旧CP失败不推进。空Topic或身份控制元数据与业务进度不同，不能把前者当成已捕获业务。

[CODE] `Capture.Run`无CP的分支必须独立于任何受管条件。本轮早期结构裁剪误删该默认分支，已恢复“内存位置→预检→Bootstrap”，并在真实组件回归中验证首次启动/重启、未完成和已完成CP错源拒绝。

## 实际证据及范围

[RUNTIME] 当前已有回归连接归属明确的两个MySQL实例：状态源A、实际复制源B，UUID不同；默认同源启动及重启正常，错配时CP/业务消息边界保持。退役JetStream-only源和旧M4初始化证据也明确拒绝，真实新库最小24表/含恢复28表。

[UNKNOWN] 探测结束后复制使用另一条连接。检查后DNS/代理/端点任意切换、运行中重定向、相同UUID的非法克隆、跨主机HA均未证明防护。没有GTID切主或同连接fencing。历史managed/旧切换CLI案例完整保存在封存版本及私人归档，已不属于当前功能验收。

源码入口：[capture.go](../internal/syncpipe/capture.go)、[retired.go](../internal/projection/retired.go)、[真实CDC回归](../internal/mysqlstore/final_polish_cdc_integration_test.go)。验证范围见[testing](testing.md)。
