// Package causal encodes a bounded, durable, single-parent execution path.
package causal

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

const HardDepth = 16
const HardBytes = 4096

var ErrInvalid = errors.New("causality_invalid")
var ErrCycle = errors.New("cycle_detected")
var ErrDepth = errors.New("depth_exceeded")

type Step struct {
	RuleID   int64 `json:"rule_id"`
	TicketID int64 `json:"ticket_id"`
}
type Cause struct {
	Format            int    `json:"format"`
	Origin            string `json:"origin"`
	RootEventID       string `json:"root_event_id"`
	ExecutionID       string `json:"execution_id,omitempty"`
	ParentExecutionID string `json:"parent_execution_id,omitempty"`
	RuleSetRevision   int64  `json:"rule_set_revision"`
	Path              []Step `json:"path"`
}

func Identity(dataset string, org, ticket, version int64) string {
	return hash(fmt.Sprintf("event:%s:%d:%d:%d", dataset, org, ticket, version))
}
func Execution(dataset string, org, ticket, version, ruleID int64) string {
	return hash(fmt.Sprintf("execution:%s:%d:%d:%d:%d", dataset, org, ticket, version, ruleID))
}
func hash(value string) string { s := sha256.Sum256([]byte(value)); return hex.EncodeToString(s[:]) }
func ValidID(id string) bool {
	b, err := hex.DecodeString(id)
	return err == nil && len(id) == 64 && len(b) == 32 && id == hex.EncodeToString(b)
}
func Root(dataset string, org, ticket, version, revision int64) Cause {
	return Cause{Format: 1, Origin: "user", RootEventID: Identity(dataset, org, ticket, version), RuleSetRevision: revision, Path: []Step{}}
}
func (c Cause) Validate(maxBytes int) error {
	if maxBytes <= 0 || maxBytes > HardBytes || c.Format != 1 || !ValidID(c.RootEventID) || c.RuleSetRevision < 0 || c.Path == nil || len(c.Path) > HardDepth {
		return ErrInvalid
	}
	if c.Origin == "user" {
		if c.ExecutionID != "" || c.ParentExecutionID != "" || len(c.Path) != 0 {
			return ErrInvalid
		}
	} else if c.Origin == "auto" {
		if len(c.Path) == 1 && c.ParentExecutionID != "" {
			return ErrInvalid
		}
		if !ValidID(c.ExecutionID) || c.RuleSetRevision == 0 || len(c.Path) == 0 || (len(c.Path) > 1 && !ValidID(c.ParentExecutionID)) || (c.ParentExecutionID != "" && !ValidID(c.ParentExecutionID)) {
			return ErrInvalid
		}
	} else {
		return ErrInvalid
	}
	seen := map[Step]bool{}
	for _, step := range c.Path {
		if step.RuleID <= 0 || step.TicketID <= 0 || seen[step] {
			return ErrInvalid
		}
		seen[step] = true
	}
	b, err := json.Marshal(c)
	if err != nil || len(b) > maxBytes {
		return ErrInvalid
	}
	return nil
}
func Next(parent Cause, rule, ticket int64, execution string, depth, maxBytes int) (Cause, error) {
	if err := parent.Validate(maxBytes); err != nil {
		return Cause{}, err
	}
	if depth < 1 || depth > HardDepth || rule <= 0 || ticket <= 0 || !ValidID(execution) {
		return Cause{}, ErrInvalid
	}
	next := Step{rule, ticket}
	for _, step := range parent.Path {
		if step == next {
			return Cause{}, ErrCycle
		}
	}
	if len(parent.Path) >= depth {
		return Cause{}, ErrDepth
	}
	out := parent
	out.Path = append(append([]Step{}, parent.Path...), next)
	out.Origin = "auto"
	out.ParentExecutionID = parent.ExecutionID
	out.ExecutionID = execution
	if err := out.Validate(maxBytes); err != nil {
		return Cause{}, err
	}
	return out, nil
}
