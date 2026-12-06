# 当前MySQL数据模型

[CODE/RUNTIME] 原完整DDL47表、旧最小M6安装31表；当前新安装最小24表、加独立恢复共28表。新建隔离库information_schema验证24→28，且只读观察保留的旧M6演示仍为31表。旧表没有被自动DROP。

原分类：业务/身份9，同步及兼容13，恢复/投影控制20，Auto4，通知1。当前分类：业务/身份9，同步8，业务闸门/审计2，恢复4，Auto4，通知1。删除19张DDL责任不是减少每请求19次访问；不据此宣称性能提升。

## 逐表责任

| 表 | 今天的职责 | 主要读写入口（internal下） | 最小M6必需 |
| --- | --- | --- | --- |
| auto_catalog | 组织规则目录、generation取消与数据集身份 | automation_config/业务事务/Auto | 是 |
| auto_event_receipts | 稳定业务身份的原子终态回执 | ExecuteAutomation/Auto | 是 |
| auto_isolations | 非法输入原字节及人工重放 | AutoConsumer/CLI | 是 |
| auto_rule_sets | 不可变冻结规则集合 | configuration/Auto/执行记录 | 是 |
| login_accounts | 密码登录资料 | session | 是 |
| notifications | 持久站内消息及已读状态 | Auto事务/当前权限API | 是 |
| sync_business_write_gate | 业务/Auto事务准入与持久冻结 | projection gate/mysqlstore | 是 |
| sync_kafka_analytics_bootstrap | 历史初始化结束向量 | AnalyticsSnapshot/CKConsumer | 是 |
| sync_kafka_cdc_checkpoint | 确认发布后的源位置 | capture/Bootstrap | 是 |
| sync_kafka_ck_deliveries | CK独立处置与重放记录 | CKConsumer/Replay | 是 |
| sync_kafka_es_deliveries | ES尝试/成功/隔离/重放记录 | Consumer/Replay | 是 |
| sync_kafka_pipeline | Topic ID及分区配置身份 | kafka_identity | 是 |
| sync_kafka_watermarks | 各分区已确认源水位 | watermark/status | 是 |
| sync_projection_control_log | 迁移来源、维护及重放审计 | gate/Auto/notifications/CLI | 是 |
| sync_rebuild_items | 完整不可变快照输入 | freeze/Run | 仅恢复 |
| sync_rebuild_jobs | 恢复输入身份、状态、报告及快照进度 | Rebuilder | 仅恢复 |
| sync_rebuild_log | 恢复阶段与故障审计 | Rebuilder | 仅恢复 |
| sync_rebuild_offsets | 独立分区接续位置及barrier | catchup/Follow | 仅恢复 |
| sync_source_watermark | 源端barrier发行边界 | capture/rebuild_tail | 是 |
| sync_worker_state | CDC/投影/Auto运行与错误观察 | syncpipe store/消费者 | 是 |
| team_members | 当前团队授权与负责人有效性 | actions/search | 是 |
| teams | 受理团队与目录有效性 | options/actions | 是 |
| ticket_comments | 可见沟通内容 | collaboration/automation_execute | 是 |
| ticket_create_requests | 创建意图与结果幂等 | create | 是 |
| ticket_histories | 每版历史、来源与有界因果 | 业务事务/CDC/analytics/rebuild | 是 |
| tickets | 当前业务状态及版本 | create/actions/list/detail | 是 |
| user_sessions | 有限期Cookie会话摘要 | session | 是 |
| users | 身份、组织、角色及有效性 | session/options/actions | 是 |

## 新安装索引

[RUNTIME] 下表来自本次新建28表隔离库的information_schema.statistics，组合列按seq_in_index排序。唯一性和业务/处置索引继续承担事务幂等、版本、权限候选及恢复扫描；没有增加新的业务优化索引。

| 表 | 索引 | 唯一 | 列 |
| --- | --- | --- | --- |
| auto_catalog | PRIMARY | 是 | organization_id |
| auto_event_receipts | idx_auto_receipt_time | 否 | organization_id,created_at |
| auto_event_receipts | PRIMARY | 是 | organization_id,ticket_id,input_version |
| auto_isolations | PRIMARY | 是 | topic_id,partition_id,record_offset |
| auto_rule_sets | PRIMARY | 是 | organization_id,revision |
| login_accounts | PRIMARY | 是 | user_id |
| login_accounts | uk_login_username | 是 | username |
| notifications | idx_notification_inbox | 否 | organization_id,recipient_id,id |
| notifications | idx_notification_unread | 否 | organization_id,recipient_id,read_at,id |
| notifications | organization_id | 否 | organization_id,ticket_id |
| notifications | organization_id_2 | 否 | organization_id,rule_set_revision |
| notifications | PRIMARY | 是 | id |
| notifications | uk_notification_execution | 是 | organization_id,execution_id |
| sync_business_write_gate | PRIMARY | 是 | gate_id |
| sync_kafka_analytics_bootstrap | PRIMARY | 是 | pipeline |
| sync_kafka_cdc_checkpoint | PRIMARY | 是 | source_name |
| sync_kafka_ck_deliveries | idx_delivery_status | 否 | status,last_seen_at |
| sync_kafka_ck_deliveries | idx_delivery_ticket | 否 | ticket_id,ticket_version |
| sync_kafka_ck_deliveries | PRIMARY | 是 | id |
| sync_kafka_ck_deliveries | uk_delivery_record | 是 | topic,partition_id,record_offset |
| sync_kafka_es_deliveries | idx_delivery_status | 否 | status,last_seen_at |
| sync_kafka_es_deliveries | idx_delivery_ticket | 否 | ticket_id,ticket_version |
| sync_kafka_es_deliveries | PRIMARY | 是 | id |
| sync_kafka_es_deliveries | uk_delivery_record | 是 | topic,partition_id,record_offset |
| sync_kafka_pipeline | PRIMARY | 是 | pipeline_name |
| sync_kafka_watermarks | PRIMARY | 是 | component,partition_id |
| sync_projection_control_log | PRIMARY | 是 | id |
| sync_rebuild_items | PRIMARY | 是 | job_id,sequence_id |
| sync_rebuild_jobs | PRIMARY | 是 | job_id |
| sync_rebuild_log | idx_rebuild_log | 否 | job_id,id |
| sync_rebuild_log | PRIMARY | 是 | id |
| sync_rebuild_offsets | PRIMARY | 是 | job_id,partition_id |
| sync_source_watermark | PRIMARY | 是 | source_name |
| sync_worker_state | PRIMARY | 是 | component |
| team_members | fk_members_team | 否 | organization_id,team_id |
| team_members | idx_members_org_user | 否 | organization_id,user_id,active,team_id |
| team_members | PRIMARY | 是 | team_id,user_id |
| teams | PRIMARY | 是 | id |
| teams | uk_teams_org_id | 是 | organization_id,id |
| ticket_comments | fk_comments_author | 否 | organization_id,author_id |
| ticket_comments | idx_comments_ticket_time | 否 | organization_id,ticket_id,created_at,id |
| ticket_comments | PRIMARY | 是 | id |
| ticket_comments | uk_comments_org_ticket_id | 是 | organization_id,ticket_id,id |
| ticket_comments | uk_comments_ticket_version | 是 | ticket_id,version |
| ticket_create_requests | idx_create_org_ticket | 否 | organization_id,ticket_id |
| ticket_create_requests | idx_create_org_user | 否 | organization_id,creator_id |
| ticket_create_requests | PRIMARY | 是 | id |
| ticket_create_requests | uk_create_ticket | 是 | ticket_id |
| ticket_create_requests | uk_create_user_request | 是 | creator_id,request_id |
| ticket_histories | fk_history_comment | 否 | organization_id,ticket_id,comment_id |
| ticket_histories | idx_history_operator | 否 | organization_id,operator_id |
| ticket_histories | idx_history_reconcile | 否 | organization_id,ticket_id,version |
| ticket_histories | idx_history_team | 否 | organization_id,responsible_team_id |
| ticket_histories | PRIMARY | 是 | id |
| ticket_histories | uk_history_ticket_version | 是 | ticket_id,version |
| tickets | fk_tickets_initial_team | 否 | organization_id,initial_team_id |
| tickets | idx_tickets_assignee_updated | 否 | organization_id,assignee_id,updated_at,id |
| tickets | idx_tickets_creator | 否 | organization_id,creator_id,updated_at,id |
| tickets | idx_tickets_status_updated | 否 | organization_id,status,updated_at,id |
| tickets | idx_tickets_team_status | 否 | organization_id,current_team_id,status,updated_at,id |
| tickets | PRIMARY | 是 | id |
| tickets | uk_tickets_no | 是 | ticket_no |
| tickets | uk_tickets_org_id | 是 | organization_id,id |
| user_sessions | idx_sessions_user_expiry | 否 | user_id,expires_at |
| user_sessions | PRIMARY | 是 | token_hash |
| users | PRIMARY | 是 | id |
| users | uk_users_auth_token | 是 | auth_token_hash |
| users | uk_users_org_id | 是 | organization_id,id |

## 退役表与调用链

[CODE] 5张JetStream表退出新安装：sync_cdc_checkpoint、sync_deliveries、sync_ck_deliveries、sync_consumer_watermarks、sync_analytics_bootstrap。006只安装worker状态，007只安装source watermark；008用显式Kafka Checkpoint DDL，不再LIKE旧表。旧切换CLI/Bootstrap接续路径移除，只保留无副作用的退役拒绝。

[CODE] 14张旧M4B表及012–015安装入口、目标owner/epoch、handoff、读选择、API boot/排空代码与相应用例一起迁出。009四表、010历史审计索引和011闸门/审计保留。删除表的完整名单及旧实例人工方案见[upgrade](upgrade.md)。

[CODE] 新版不解释旧持久状态；旧已初始化记录或安装证据拒绝，查询失败不当未安装。旧空兼容表和已初始化Kafka边界可保留，不自动清理。完全丢失旧证据的损坏库恢复仍为UNKNOWN，需要人工核验及原封存版本。
