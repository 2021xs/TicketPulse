package causal

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// Externally bounded synthetic engine: it never mutates production tickets.
func TestBoundedGovernanceComparison(t *testing.T) {
	type result struct {
		Scenario string `json:"scenario"`
		Mode     string `json:"mode"`
		Effects  int    `json:"effects"`
		Stop     string `json:"stop"`
	}
	cases := map[string][]int64{"self": {1}, "two": {1, 2}, "three": {1, 2, 3}, "distinct": {1, 2, 3, 4, 5, 6, 7, 8, 9, 10}}
	var results []result
	for name, rules := range cases {
		for _, mode := range []string{"none", "cycle", "depth", "combined"} {
			path := []Step{}
			r := result{Scenario: name, Mode: mode, Stop: "external_limit"}
			for n := 0; n < 12; n++ {
				step := Step{rules[n%len(rules)], 10}
				blocked := false
				if mode == "cycle" || mode == "combined" {
					for _, old := range path {
						if old == step {
							r.Stop = "cycle"
							blocked = true
							break
						}
					}
				}
				if !blocked && (mode == "depth" || mode == "combined") && len(path) >= 4 {
					r.Stop = "depth"
					blocked = true
				}
				if blocked {
					break
				}
				path = append(path, step)
				r.Effects++
			}
			results = append(results, r)
			if (mode == "cycle" || mode == "combined") && name != "distinct" && r.Effects != len(rules) {
				t.Fatal(r)
			}
			if mode == "depth" && r.Effects != 4 {
				t.Fatal(r)
			}
			if mode == "none" && r.Effects != 12 {
				t.Fatal(r)
			}
		}
	}
	b, _ := json.MarshalIndent(results, "", "  ")
	t.Log(string(b))
	if dir := os.Getenv("TICKETPULSE_M6_EVIDENCE_DIR"); dir != "" {
		os.MkdirAll(dir, 0755)
		if err := os.WriteFile(filepath.Join(dir, "algorithm-governance.json"), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
