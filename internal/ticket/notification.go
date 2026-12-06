package ticket

import "time"

type Notification struct {
	ID         int64      `json:"id"`
	TicketID   int64      `json:"ticket_id,omitempty"`
	Title      string     `json:"title"`
	Body       string     `json:"body,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	ReadAt     *time.Time `json:"read_at"`
	Accessible bool       `json:"accessible"`
}
type NotificationPage struct {
	Items      []Notification `json:"items"`
	Unread     int64          `json:"unread"`
	HasMore    bool           `json:"has_more"`
	NextBefore int64          `json:"next_before,omitempty"`
}
