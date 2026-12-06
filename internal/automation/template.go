package automation

import (
	"strings"
	"ticketpulse/internal/ticket"
	"unicode/utf8"
)

var templateKeys = []string{"ticket_no", "title", "status", "priority"}

// ValidateTemplate accepts literal text and four exact tokens, without expression evaluation.
func ValidateTemplate(text string, limit int) error {
	if !utf8.ValidString(text) || strings.TrimSpace(text) == "" || utf8.RuneCountInString(text) > limit {
		return ticket.Invalid("通知文本长度无效")
	}
	for _, key := range templateKeys {
		text = strings.ReplaceAll(text, "{{"+key+"}}", "")
	}
	if strings.Contains(text, "{{") || strings.Contains(text, "}}") {
		return ticket.Invalid("不支持的通知变量")
	}
	return nil
}

func RenderNotification(text string, t ticket.Ticket, limit int) (string, error) {
	if err := ValidateTemplate(text, limit); err != nil {
		return "", err
	}
	status := map[string]string{"pending": "待处理", "in_progress": "处理中", "awaiting_confirmation": "待确认", "closed": "已关闭"}[t.Status]
	priority := map[string]string{"low": "低", "medium": "中", "high": "高", "urgent": "紧急"}[t.Priority]
	// Replace once: field contents containing token-like text are always literal.
	out := strings.NewReplacer("{{ticket_no}}", t.TicketNo, "{{title}}", t.Title, "{{status}}", status, "{{priority}}", priority).Replace(text)
	if utf8.RuneCountInString(out) > limit {
		return "", ticket.Invalid("替换后的通知文本超出长度限制")
	}
	return out, nil
}
