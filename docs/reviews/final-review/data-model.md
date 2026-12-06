# 完整数据模型与恢复资源清单

> **历史审计的公开副本（2026-12-06，Final Polish 之前）。** 下文的373项清单、未提交状态、UX01–UX08及SRC01结论保留审计当时事实；当前382项正式版本已封存为 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)。后续修复及真实验收见 [Final Polish](../final-polish/Final-Polish-Delivery.md)。公开副本只脱敏和修复链接，未删除负面实验、UNKNOWN或架构限制。历史源码行号保留在文字中；源码链接定位封存文件，行号可能因后续修复变化。原始日志、运行数据、源码压缩包及大规模实验资产均 [留在本地](../../evidence/index.md#final-review)，不作为公开下载承诺。

CODE：从当前db/schema.sql及001–017迁移逐表去重得到47张MySQL表。本轮体验库31张，完整安装46表是017前口径。存在表不代表已初始化全部能力，旧兼容与可选M4表单列。逐项索引原文见[evidence/ddl-inventory.json](../../evidence/index.md#final-review)。

| 表 | 职责 | DDL / 索引定位 |
| --- | --- | --- |
| users | 当前组织/角色/有效身份 | [db/schema.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/schema.sql)；PRIMARY KEY (id),; UNIQUE KEY uk_users_org_id (organization_id, id),; UNIQUE KEY uk_users_auth_token (auth_token_hash), |
| login_accounts | 登录账号与bcrypt哈希 | [db/schema.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/schema.sql)；PRIMARY KEY (user_id),; UNIQUE KEY uk_login_username (username), |
| user_sessions | 有限期会话摘要 | [db/schema.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/schema.sql)；PRIMARY KEY (token_hash),; KEY idx_sessions_user_expiry (user_id, expires_at), |
| teams | 受理团队与当前有效性 | [db/schema.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/schema.sql)；PRIMARY KEY (id),; UNIQUE KEY uk_teams_org_id (organization_id, id), |
| team_members | 当前成员授权 | [db/schema.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/schema.sql)；PRIMARY KEY (team_id, user_id),; KEY idx_members_org_user (organization_id, user_id, active, team_id), |
| tickets | 当前权威工单状态/版本 | [db/schema.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/schema.sql)；PRIMARY KEY (id),; UNIQUE KEY uk_tickets_no (ticket_no),; UNIQUE KEY uk_tickets_org_id (organization_id, id),; KEY idx_tickets_creator (organization_id, creator_id, updated_at DESC, id DESC),; KEY idx_tickets_team_status (organization_id, current_team_id, status, updated_at DESC, id DESC),; KEY idx_tickets_assignee_updated (organization_id, assignee_id, updated_at DESC, id DESC),; KEY idx_tickets_status_updated (organization_id, status, updated_at DESC, id DESC), |
| ticket_comments | 评论原文与关联版本 | [db/schema.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/schema.sql)；PRIMARY KEY (id),; UNIQUE KEY uk_comments_org_ticket_id (organization_id, ticket_id, id),; UNIQUE KEY uk_comments_ticket_version (ticket_id, version),; KEY idx_comments_ticket_time (organization_id, ticket_id, created_at, id), |
| ticket_histories | 每版本不可变Before/After/来源/因果 | [db/schema.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/schema.sql)；PRIMARY KEY (id),; UNIQUE KEY uk_history_ticket_version (ticket_id, version),; KEY idx_history_reconcile (organization_id, ticket_id, version),; KEY idx_history_operator (organization_id, operator_id),; KEY idx_history_team (organization_id, responsible_team_id), |
| ticket_create_requests | 创建意图/内容摘要/最终关联 | [db/schema.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/schema.sql)；PRIMARY KEY (id),; UNIQUE KEY uk_create_user_request (creator_id, request_id),; UNIQUE KEY uk_create_ticket (ticket_id),; KEY idx_create_org_user (organization_id, creator_id),; KEY idx_create_org_ticket (organization_id, ticket_id), |
| sync_cdc_checkpoint | 旧JetStream捕获检查点，兼容保留 | [db/migrations/006_search_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/006_search_sync.sql)；source_name VARCHAR(64) NOT NULL PRIMARY KEY, |
| sync_worker_state | capture/es/ck心跳与最后错误 | [db/migrations/006_search_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/006_search_sync.sql)；component VARCHAR(64) NOT NULL PRIMARY KEY, |
| sync_deliveries | 旧JetStream ES处置，当前不写 | [db/migrations/006_search_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/006_search_sync.sql)；stream_sequence BIGINT UNSIGNED NOT NULL PRIMARY KEY, |
| sync_ck_deliveries | 旧JetStream CK处置，当前不写 | [db/migrations/007_analytics_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/007_analytics_sync.sql)；CREATE TABLE IF NOT EXISTS sync_ck_deliveries LIKE sync_deliveries; |
| sync_source_watermark | 源提交barrier | [db/migrations/007_analytics_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/007_analytics_sync.sql)；source_name VARCHAR(64) NOT NULL PRIMARY KEY, |
| sync_consumer_watermarks | 旧流序列水位，兼容保留 | [db/migrations/007_analytics_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/007_analytics_sync.sql)；component VARCHAR(64) NOT NULL PRIMARY KEY, |
| sync_analytics_bootstrap | 旧历史初始化终点，兼容保留 | [db/migrations/007_analytics_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/007_analytics_sync.sql)；pipeline VARCHAR(64) NOT NULL PRIMARY KEY, |
| sync_kafka_cdc_checkpoint | 正式已确认Kafka发布源位置 | [db/migrations/008_kafka_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/008_kafka_sync.sql)；CREATE TABLE IF NOT EXISTS sync_kafka_cdc_checkpoint LIKE sync_cdc_checkpoint; |
| sync_kafka_pipeline | Topic名称/ID/分区数 | [db/migrations/008_kafka_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/008_kafka_sync.sql)；pipeline_name VARCHAR(64) NOT NULL PRIMARY KEY, |
| sync_kafka_es_deliveries | ES逐物理位置处置/隔离/重放 | [db/migrations/008_kafka_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/008_kafka_sync.sql)；id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,; UNIQUE KEY uk_delivery_record(topic,partition_id,record_offset),; KEY idx_delivery_status(status,last_seen_at),; KEY idx_delivery_ticket(ticket_id,ticket_version), |
| sync_kafka_ck_deliveries | CK独立处置 | [db/migrations/008_kafka_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/008_kafka_sync.sql)；CREATE TABLE IF NOT EXISTS sync_kafka_ck_deliveries LIKE sync_kafka_es_deliveries; |
| sync_kafka_watermarks | 组/分区确认的源barrier | [db/migrations/008_kafka_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/008_kafka_sync.sql)；PRIMARY KEY(component,partition_id) |
| sync_kafka_analytics_bootstrap | 历史初始化分区终点向量 | [db/migrations/008_kafka_sync.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/008_kafka_sync.sql)；pipeline VARCHAR(64) NOT NULL PRIMARY KEY, |
| sync_rebuild_jobs | 固定任务输入身份/阶段/报告 | [db/migrations/009_rebuild.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/009_rebuild.sql)；job_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, |
| sync_rebuild_items | 持久完整快照条目 | [db/migrations/009_rebuild.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/009_rebuild.sql)；PRIMARY KEY(job_id,sequence_id), |
| sync_rebuild_offsets | 任务独立next_offset | [db/migrations/009_rebuild.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/009_rebuild.sql)；PRIMARY KEY(job_id,partition_id), |
| sync_rebuild_log | 重建阶段审计 | [db/migrations/009_rebuild.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/009_rebuild.sql)；id BIGINT AUTO_INCREMENT PRIMARY KEY,; KEY idx_rebuild_log(job_id,id) |
| sync_business_write_gate | 合作业务写入维护冻结 | [db/migrations/011_projection_control.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/011_projection_control.sql)；gate_id TINYINT PRIMARY KEY, |
| sync_projection_versions | ACTIVE/PREPARED不可变目标 | [db/migrations/011_projection_control.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/011_projection_control.sql)；version_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,; UNIQUE KEY uk_projection_active(active_slot), |
| sync_projection_progress_bindings | 原在线进度归属 | [db/migrations/011_projection_control.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/011_projection_control.sql)；component VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, |
| sync_projection_control_log | 安装/冻结/配置维护来源审计 | [db/migrations/011_projection_control.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/011_projection_control.sql)；id BIGINT AUTO_INCREMENT PRIMARY KEY, |
| sync_projection_handoffs | 候选消费接续阶段 | [db/migrations/012_projection_handoff.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/012_projection_handoff.sql)；handoff_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,; UNIQUE KEY uk_handoff_version(version_id),; UNIQUE KEY uk_handoff_job(job_id), |
| sync_projection_handoff_partitions | 候选分区起点与验证边界 | [db/migrations/012_projection_handoff.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/012_projection_handoff.sql)；PRIMARY KEY(handoff_id,component,partition_id), |
| sync_projection_target_owners | 合作writer owner/epoch/named lock | [db/migrations/012_projection_handoff.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/012_projection_handoff.sql)；target_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, |
| sync_projection_handoff_log | 候选接续审计 | [db/migrations/012_projection_handoff.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/012_projection_handoff.sql)；id BIGINT AUTO_INCREMENT PRIMARY KEY,; KEY idx_handoff_log(handoff_id,id) |
| sync_projection_deliveries | 版本目标逐物理位置处置 | [db/migrations/012_projection_handoff.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/012_projection_handoff.sql)；PRIMARY KEY(version_id,component,topic,partition_id,record_offset),; KEY idx_projection_delivery_status(version_id,component,status,last_seen_at),; KEY idx_projection_delivery_event(version_id,component,event_id,partition_id), |
| sync_projection_worker_state | 候选owner/member/generation观察 | [db/migrations/012_projection_handoff.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/012_projection_handoff.sql)；PRIMARY KEY(version_id,component), |
| sync_projection_watermarks | 候选各分区barrier | [db/migrations/012_projection_handoff.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/012_projection_handoff.sql)；PRIMARY KEY(version_id,component,partition_id), |
| sync_projection_read_selection | API当前读目标/单调修订 | [db/migrations/013_projection_read_control.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/013_projection_read_control.sql)；selector_id TINYINT PRIMARY KEY, |
| sync_projection_read_switches | 切换/反向恢复意图与proof | [db/migrations/013_projection_read_control.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/013_projection_read_control.sql)；operation_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,; UNIQUE KEY uk_read_switch_marker(marker_id),; KEY idx_read_switch_stage(stage,operation_id), |
| sync_projection_read_execution | 排空/提交/就绪证明 | [db/migrations/014_projection_read_runtime.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/014_projection_read_runtime.sql)；operation_id VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, |
| sync_projection_api_boots | API真实boot/进程观察 | [db/migrations/014_projection_read_runtime.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/014_projection_read_runtime.sql)；boot_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, |
| sync_projection_legacy_boots | legacy writer同机观察，非fencing | [db/migrations/015_projection_read_rollback.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/015_projection_read_rollback.sql)；boot_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,; KEY idx_legacy_component(component,group_id,heartbeat_at), |
| auto_catalog | 当前集合/取消墓碑/dataset/legacy边界 | [db/migrations/016_automation.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/016_automation.sql)；organization_id BIGINT NOT NULL PRIMARY KEY, |
| auto_rule_sets | 不可变完整集合与语义/hash | [db/migrations/016_automation.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/016_automation.sql)；PRIMARY KEY(organization_id,revision), |
| auto_event_receipts | 稳定输入键与效果同事务的终态 | [db/migrations/016_automation.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/016_automation.sql)；PRIMARY KEY(organization_id,ticket_id,input_version),; KEY idx_auto_receipt_time(organization_id,created_at), |
| auto_isolations | 非法物理消息原文/位置/原因 | [db/migrations/016_automation.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/016_automation.sql)；PRIMARY KEY(topic_id,partition_id,record_offset), |
| notifications | 本人站内消息/已读/执行来源 | [db/migrations/017_notifications.sql](https://github.com/2021xs/TicketPulse/blob/v1.0.0-final/db/migrations/017_notifications.sql)；id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,; UNIQUE KEY uk_notification_execution(organization_id,execution_id),; KEY idx_notification_inbox(organization_id,recipient_id,id),; KEY idx_notification_unread(organization_id,recipient_id,read_at,id), |

## Kafka资源

CODE：业务Topic为`ticketpulse.<schema>.tickets.v1`，默认3分区，Key=十进制Ticket ID。snapshot/live/watermark共用Topic。默认RF1/minISR1，acks=all、幂等Producer、有限重试；保留-1仍受实际磁盘限制。

| 用途 | Group / 进度 | 推进条件 |
| --- | --- | --- |
| ES在线 | `<topic>.es.v1` | 投影成功或持久隔离后提交下一Offset |
| CK在线 | `<topic>.ck.v1` | 事实与状态成功或持久隔离后提交 |
| Auto | `<topic>.auto.v1` | 回执/非法隔离持久；确定无匹配/快照旧历史忽略；暂错保留 |
| 候选ES/CK | handoff保存的版本化组 | 精确pinned向量初始化一次，后续真实组Offset |
| 重建Tail | `sync_rebuild_offsets`任务分区位置 | 写目标后保存，不提交在线组位置 |

## RedisKey

CODE：同namespace实例共享；不同namespace独立。三个Key共同Hash Tag，Cluster同槽满足多Key原子调用但造成全局热点；本项目未运行Cluster。

| Key | 状态 | TTL |
| --- | --- | --- |
| `{namespace}:token:global` | token与at字符串 | burst/rate+1s |
| `{namespace}:token:org:<id>` | 组织token与at | burst/rate+1s |
| `{namespace}:gcra:global` | 微秒TAT | max(0,TAT-now)+1s |
| `{namespace}:gcra:org:<id>` | 组织微秒TAT | 同上 |
| `{namespace}:config` | algorithm/global rate/burst/org rate/burst签名 | 成功申请涉及的最大恢复时间+1s |

两算法不同时共管一额度；同namespace混配置/算法拒绝。Quota与MySQL无分布式事务，失败可能浪费额度，响应不明不退款。Redis重启丢状态可恢复新burst。

## ES / ClickHouse

CODE：ES `_id=TicketID`，strict external业务版本，旧/同版409只在version_conflict类型时当已应用；当前MySQL再授权并返回字段。CK `ticket_events`和`ticket_states`为MergeTree，ORDER BY(org,ticket,version)，无业务物理唯一；query做first/latest和同键内容冲突检查。A/B各自目标索引/CK空间与物理UUID独立，当前详情仍来自MySQL。
