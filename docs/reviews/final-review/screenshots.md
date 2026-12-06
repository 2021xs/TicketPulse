# 全量真实Chrome页面截图

> **历史审计的公开副本（2026-12-06，Final Polish 之前）。** 下文的373项清单、未提交状态、UX01–UX08及SRC01结论保留审计当时事实；当前382项正式版本已封存为 [`v1.0.0-final`](https://github.com/2021xs/TicketPulse/tree/v1.0.0-final)。后续修复及真实验收见 [Final Polish](../final-polish/Final-Polish-Delivery.md)。公开副本只脱敏和修复链接，未删除负面实验、UNKNOWN或架构限制。历史源码行号保留在文字中；源码链接定位封存文件，行号可能因后续修复变化。原始日志、运行数据、源码压缩包及大规模实验资产均 [留在本地](../../evidence/index.md#final-review)，不作为公开下载承诺。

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
