package automation

import (
	"testing"
	"ticketpulse/internal/ticket"
)

func TestDeterministicMatchAndPriorityConflict(t *testing.T) {
	rule := Rule{ID: 1, Name: "assign", Priority: 10, Enabled: true, Generation: 1, OperatorID: 5, Trigger: "created", Condition: Condition{Status: "pending", Unassigned: true}, Action: Action{Kind: "assign", AssigneeID: 3, Weight: 2}}
	set := RuleSet{OrganizationID: 1, Revision: 1, Semantics: 1, Rules: []Rule{rule}}
	if err := set.Validate(); err != nil {
		t.Fatal(err)
	}
	h := ticket.History{Action: ticket.ActionCreated, After: ticket.State{Status: "pending"}}
	if got := set.Select(h); got.Rule == nil || got.Rule.ID != 1 {
		t.Fatal(got)
	}
	second := rule
	second.ID = 2
	set.Rules = append(set.Rules, second)
	got := set.Select(h)
	if got.Rule != nil || got.Reason != "priority_tie" {
		t.Fatal(got)
	}
	set.Rules[1].Priority = 11
	got = set.Select(h)
	if got.Rule == nil || got.Rule.ID != 2 || got.Matches[0] != 2 {
		t.Fatal(got)
	}
	h.After.Status = "closed"
	if len(set.Select(h).Matches) != 0 {
		t.Fatal("condition used mutable state")
	}
}
func TestAssigneeChangeAndCancelGeneration(t *testing.T) {
	a, b := int64(3), int64(11)
	h := ticket.History{Action: ticket.ActionAssigneeTransferred, Before: &ticket.State{AssigneeID: &a}, After: ticket.State{AssigneeID: &b}}
	if !trigger("assignee_changed", h) {
		t.Fatal("change missing")
	}
	h.After.AssigneeID = &a
	if trigger("assignee_changed", h) {
		t.Fatal("unchanged triggered")
	}
	c := Catalog{Enabled: true, Generations: map[int64]int64{1: 2}, DisabledThrough: 1}
	r := Rule{ID: 1, Generation: 2}
	if c.Allows(r, 1) || !c.Allows(r, 2) {
		t.Fatal(c)
	}
	r.Generation = 1
	if c.Allows(r, 2) {
		t.Fatal("old generation resurrected")
	}
}
