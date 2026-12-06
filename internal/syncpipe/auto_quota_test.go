package syncpipe

import (
	"context"
	"strings"
	"testing"
)

func TestAutoRejectsMissingSharedQuotaBeforeAnyIO(t *testing.T) {
	c := &AutoConsumer{}
	err := c.Init(context.Background())
	if err == nil || !strings.Contains(err.Error(), "AUTO_SHARED_QUOTA_REQUIRED") {
		t.Fatal("implicit unprotected execution admitted", err)
	}
}
