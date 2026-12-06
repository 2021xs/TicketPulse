package causal

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestCycleDepthAndIndependentRoots(t *testing.T) {
	root := Root("dataset", 1, 10, 1, 1)
	parent := root
	for _, rule := range []int64{1, 2, 3} {
		var err error
		parent, err = Next(parent, rule, 10, Execution("dataset", 1, 10, rule, rule), 8, 2048)
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Next(parent, 1, 10, Execution("dataset", 1, 10, 4, 1), 8, 2048); !errors.Is(err, ErrCycle) {
		t.Fatal(err)
	}
	if _, err := Next(parent, 4, 10, Execution("dataset", 1, 10, 4, 4), 3, 2048); !errors.Is(err, ErrDepth) {
		t.Fatal(err)
	}
	if _, err := Next(parent, 1, 11, Execution("dataset", 1, 11, 4, 1), 8, 2048); err != nil {
		t.Fatal("different ticket", err)
	}
	newer := Root("dataset", 1, 10, 2, 1)
	if newer.RootEventID == root.RootEventID {
		t.Fatal("independent operation shares root")
	}
	if _, err := Next(newer, 1, 10, Execution("dataset", 1, 10, 2, 1), 8, 2048); err != nil {
		t.Fatal(err)
	}
	if len(root.Path) != 0 {
		t.Fatal("parent was mutated")
	}
	raw, _ := json.Marshal(parent)
	var restored Cause
	json.Unmarshal(raw, &restored)
	if restored.Validate(2048) != nil {
		t.Fatal(restored)
	}
}
func TestMissingTruncatedAndIllegalCause(t *testing.T) {
	c := Root("d", 1, 1, 1, 1)
	c.Origin = "auto"
	if c.Validate(2048) == nil {
		t.Fatal("missing auto path accepted")
	}
	c, _ = Next(Root("d", 1, 1, 1, 1), 1, 1, Execution("d", 1, 1, 1, 1), 8, 2048)
	c.Path = nil
	if c.Validate(2048) == nil {
		t.Fatal("truncated accepted")
	}
	c = Root("d", 1, 1, 1, 1)
	c.RootEventID = "not-an-id"
	if c.Validate(2048) == nil {
		t.Fatal("identity accepted")
	}
	c = Root("d", 1, 1, 1, 1)
	if c.Validate(10) == nil {
		t.Fatal("oversize accepted")
	}
}
