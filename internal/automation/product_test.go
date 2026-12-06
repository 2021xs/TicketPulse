package automation

import (
	"encoding/json"
	"strings"
	"testing"
	"ticketpulse/internal/ticket"
)

func TestProductStateTransitionsAndLegacyEncoding(t *testing.T) {
	// This exact serialized semantics=1 fixture predates the product extension.
	raw := `{"organization_id":1,"revision":1,"semantics":1,"rules":[{"id":1,"name":"assign","priority":100,"enabled":true,"generation":1,"operator_id":5,"trigger":"created","condition":{},"action":{"kind":"assign","assignee_id":3,"weight":1}}]}`
	var set RuleSet
	if err := json.Unmarshal([]byte(raw), &set); err != nil {
		t.Fatal(err)
	}
	if err := set.Validate(); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(set)
	if string(encoded) != raw {
		t.Fatal("legacy hash input changed", string(encoded))
	}
	set.Rules[0].Trigger = "awaiting_confirmation"
	if set.Validate() == nil {
		t.Fatal("legacy interpreter accepted new trigger")
	}
	set.Semantics = 2
	if err := set.Validate(); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		trigger, action, before, after string
		want                           bool
	}{
		{"awaiting_confirmation", ticket.ActionResolved, "in_progress", "awaiting_confirmation", true},
		{"awaiting_confirmation", ticket.ActionCommented, "awaiting_confirmation", "awaiting_confirmation", false},
		{"closed", ticket.ActionClosed, "awaiting_confirmation", "closed", true},
		{"closed", ticket.ActionManuallyClosed, "in_progress", "closed", true},
		{"reopened", ticket.ActionReopened, "awaiting_confirmation", "in_progress", true},
		{"reopened", ticket.ActionReopenedRequeued, "awaiting_confirmation", "pending", true},
		{"reopened", ticket.ActionManagementReopened, "awaiting_confirmation", "pending", true},
		{"reopened", ticket.ActionProcessingStarted, "pending", "in_progress", false},
	}
	for _, c := range cases {
		t.Run(c.trigger+"/"+c.action, func(t *testing.T) {
			h := ticket.History{Action: c.action, Before: &ticket.State{Status: c.before}, After: ticket.State{Status: c.after}}
			if got := trigger(c.trigger, h); got != c.want {
				t.Fatal(got, c)
			}
		})
	}
	if trigger("closed", ticket.History{Action: ticket.ActionCreated, After: ticket.State{Status: "closed"}}) {
		t.Fatal("creation became a transition")
	}
}

func TestProductNotificationTemplatesAreLiteralAndBounded(t *testing.T) {
	for _, bad := range []string{"", "{{description}}", "{{title.length}}", "{{ title }}", "{{", "}}", strings.Repeat("字", 201)} {
		if ValidateTemplate(bad, 200) == nil {
			t.Fatal("accepted", bad)
		}
	}
	ticket := ticket.Ticket{Title: "{{status}}<script>literal</script>", TicketNo: "TP-1", Status: "awaiting_confirmation", Priority: "high"}
	got, err := RenderNotification("{{ticket_no}} {{title}} {{status}} {{priority}}", ticket, 200)
	if err != nil || got != "TP-1 {{status}}<script>literal</script> 待确认 高" {
		t.Fatal(got, err)
	}
	ticket.Title = strings.Repeat("字", 200)
	if _, err = RenderNotification("prefix {{title}}", ticket, 200); err == nil {
		t.Fatal("unbounded expansion")
	}
	rule := Rule{ID: 1, Name: "notify", Priority: 100, Enabled: true, Generation: 1, OperatorID: 5, Trigger: "created", Action: Action{Kind: "notify", Recipient: "creator", Title: "进展", Content: "{{title}}", Weight: 1}}
	set := RuleSet{OrganizationID: 1, Revision: 1, Semantics: 1, Rules: []Rule{rule}}
	if set.Validate() == nil {
		t.Fatal("legacy notify accepted")
	}
	set.Semantics = 2
	if err = set.Validate(); err != nil {
		t.Fatal(err)
	}
	set.Rules[0].Action.Recipient = "expression:team"
	if set.Validate() == nil {
		t.Fatal("dynamic recipient accepted")
	}
}
