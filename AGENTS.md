# TicketPulse 维护约定

- 用户最新授权确定范围；当前只保留工单协作、有限ECA自动化、异步搜索/统计和必要独立恢复。不得自行扩展业务、中间件、HA或性能研究。
- 修改前记录分支、HEAD、工作区及源码摘要，保护未提交内容、历史证据和当前进程；不reset/clean覆盖用户资产。不擅自提交、打标签、推送或操作未知资源。
- 业务状态、版本、历史与对应原子回执同事务。写操作校验当前身份/组织/团队与expected_version；前端隐藏入口不能替代权限。
- Cookie写请求校验Origin/CSRF，密码bcrypt、会话仅存SHA-256。凭据、运行数据和原始大型实验不进入公开仓库；示例均为合成数据。
- Auto继承原不可变规则与持久因果，保持取消代次、稳定业务身份、防循环/深度与单Action。通知不增加版本或产生工单CDC。
- 正式共享限流仅Redis令牌桶，全局/组织Lua共同判断；额度和在途控制在事务前，有界失败不commit Offset、不自动fail-open。
- CDC在Bootstrap/Checkpoint/快照前核对实际TCP源UUID。Kafka确认后推进CP，下游成功或隔离持久化后commit Offset。ES再用当前MySQL授权/版本复核；CK规范去重不依赖merge。
- 恢复使用独立新命名空间、不可变输入、独立Offset、源barrier及内容对账；控制写入绑定作业持锁连接。旧初始化控制明确拒绝，不自动DROP或恢复被退役协议。
- 测试只使用明确归属的随机隔离资源，禁止删除已有业务/实验数据或停止未知进程。常用命令：make test/race/vet/build；实际组件门禁见docs/testing.md。
- 结论标记CODE/RUNTIME/INFER/UNKNOWN，量化观察注明版本/规模/基线与限制。失败及DEFER保留学习价值，不能包装成生产收益。Coding Agent参与事实和历史提交不改写。
