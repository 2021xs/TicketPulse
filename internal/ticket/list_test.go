package ticket

import "testing"

func TestListStatusFilterBoundaries(t *testing.T) {
	base := ListRequest{View: ViewAssignedToMe, Page: 1, PageSize: 10}
	for _, statuses := range [][]string{{StatusPending, StatusInProgress}, {StatusAwaitingConfirmation}, nil} {
		r := base
		r.Statuses = statuses
		if err := r.Validate(); err != nil {
			t.Fatal(statuses, err)
		}
	}
	for _, statuses := range [][]string{{""}, {"unknown"}, {StatusPending, StatusPending}, {StatusPending, StatusInProgress, StatusAwaitingConfirmation, StatusClosed, StatusClosed}} {
		r := base
		r.Statuses = statuses
		if r.Validate() == nil {
			t.Fatal("invalid states accepted", statuses)
		}
	}
}
