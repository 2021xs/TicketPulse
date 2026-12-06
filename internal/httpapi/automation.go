package httpapi

import (
	"context"
	"net/http"
	"ticketpulse/internal/automation"
	"ticketpulse/internal/ticket"
)

type AutomationService interface {
	SaveAutomation(context.Context, int64, automation.SaveRequest) (automation.RuleSet, error)
	AutomationCatalog(context.Context, int64) (automation.Catalog, error)
	AutomationRuleSet(context.Context, int64, int64) (automation.RuleSet, error)
}

func (a *API) automationConfig(w http.ResponseWriter, r *http.Request) {
	user, err := a.user(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	profile, err := a.service.CurrentUser(r.Context(), user)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !profile.User.IsManager() {
		a.fail(w, r, ticket.ErrActionForbidden)
		return
	}
	catalog, err := a.options.Automation.AutomationCatalog(r.Context(), profile.User.OrganizationID)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	var set automation.RuleSet
	if catalog.Revision > 0 {
		set, err = a.options.Automation.AutomationRuleSet(r.Context(), profile.User.OrganizationID, catalog.Revision)
		if err != nil {
			a.fail(w, r, err)
			return
		}
	}
	respond(w, http.StatusOK, map[string]any{"catalog": catalog, "rule_set": set})
}
func (a *API) saveAutomation(w http.ResponseWriter, r *http.Request) {
	user, err := a.user(r)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	var request automation.SaveRequest
	if !a.decodeRequest(w, r, &request, "expected_revision、enabled、rules") {
		return
	}
	set, err := a.options.Automation.SaveAutomation(r.Context(), user, request)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	respond(w, http.StatusOK, set)
}
