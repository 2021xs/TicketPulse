package flowlimit

import (
	"math"
	"testing"
)

func TestQuotaRejectsNonFiniteAndInvalidBounds(t *testing.T) {
	valid := Config{Global: Limit{Rate: 10, Burst: 4}, Organization: Limit{Rate: 2, Burst: 2}, Prefix: "valid"}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, rate := range []float64{math.NaN(), math.Inf(1), 0, 100001} {
		c := valid
		c.Global.Rate = rate
		if c.Validate() == nil {
			t.Fatal("bad rate accepted", rate)
		}
	}
	for _, burst := range []int64{0, 10001} {
		c := valid
		c.Organization.Burst = burst
		if c.Validate() == nil {
			t.Fatal("bad burst accepted")
		}
	}
	for _, prefix := range []string{"", "{other}", "a:b"} {
		c := valid
		c.Prefix = prefix
		if c.Validate() == nil {
			t.Fatal("invalid namespace accepted")
		}
	}
}
