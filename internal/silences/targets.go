// The read endpoints of the silence management API: the target list
// (FR-S1) and the current alerts of one target (FR-S2). The target list
// renders what the poller published plus the ownership flag (FR-O5); the
// alerts endpoint answers from the replica's role: the owner's snapshot, or
// a fresh upstream fetch on a replica that does not own the target.
package silences

import (
	"net/http"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/poller"
)

// targetView is one entry of the targets list.
type targetView struct {
	Name       string     `json:"name"`
	State      string     `json:"state"`
	Owned      bool       `json:"owned"`
	URLs       []urlView  `json:"urls"`
	Firing     int        `json:"firing"`
	Suppressed int        `json:"suppressed"`
	LastPoll   *time.Time `json:"lastPoll,omitempty"`
}

// urlView is the last known state of one configured URL.
type urlView struct {
	URL   string `json:"url"`
	State string `json:"state"`
	Error string `json:"error,omitempty"`
}

// handleTargets answers GET /api/v1/targets with the target list sorted by
// name, as the poller publishes it. Before the first poll a target is
// unknown; after a poll it is active or down; a target this replica does
// not own is unowned, whatever its polls last reported.
func (h *Handler) handleTargets(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	statuses := h.poller.Statuses()
	data := make([]targetView, 0, len(statuses))
	for _, s := range statuses {
		data = append(data, newTargetView(s))
	}
	writeSuccess(w, data)
}

// newTargetView renders one status snapshot for the targets list.
func newTargetView(s poller.Status) targetView {
	urls := make([]urlView, 0, len(s.URLs))
	for _, u := range s.URLs {
		urls = append(urls, urlView{URL: u.URL, State: string(u.State), Error: u.Error})
	}
	return targetView{
		Name:       s.Target,
		State:      targetState(s),
		Owned:      s.Owned,
		URLs:       urls,
		Firing:     s.Firing,
		Suppressed: s.Suppressed,
		LastPoll:   timePtr(s.LastPoll),
	}
}

// targetState derives the target-level state. The ownership is checked
// first (FR-O5): a target this replica does not own is unowned - its last
// poll result says nothing about now, because this replica stopped polling
// it. Otherwise: unknown before the first poll, then the outcome of the
// last poll (active when at least one URL answered, down when every URL
// failed).
func targetState(s poller.Status) string {
	switch {
	case !s.Owned:
		return targetStateUnowned
	case s.LastPoll.IsZero():
		return targetStateUnknown
	case s.Up:
		return targetStateActive
	default:
		return targetStateDown
	}
}

// alertStatusView is the status block of an alert view.
type alertStatusView struct {
	State       string   `json:"state"`
	SilencedBy  []string `json:"silencedBy"`
	InhibitedBy []string `json:"inhibitedBy"`
}

// alertView is one entry of a target's alert snapshot. Labels and
// annotations are always objects (never null) and the zero endsAt of an
// Alertmanager alert is omitted instead of leaking the zero sentinel. The
// source fields appear only on decorated alerts: an alert without them is
// passed through untouched.
type alertView struct {
	Labels            map[string]string `json:"labels"`
	Annotations       map[string]string `json:"annotations"`
	StartsAt          *time.Time        `json:"startsAt,omitempty"`
	EndsAt            *time.Time        `json:"endsAt,omitempty"`
	GeneratorURL      string            `json:"generatorURL,omitempty"`
	Fingerprint       string            `json:"fingerprint"`
	SourceFingerprint string            `json:"sourceFingerprint,omitempty"`
	SourceLabels      map[string]string `json:"sourceLabels,omitempty"`
	Status            alertStatusView   `json:"status"`
}

// handleTargetAlerts answers GET /api/v1/targets/{target}/alerts with the
// alerts of the target. The owning replica serves its last successful poll
// snapshot, in snapshot order (sorted by relayed fingerprint); a replica
// that does not own the target fetches fresh from Alertmanager (an upstream
// call under the shared limiter) and answers the fresh view, so every
// replica of a deployment can serve the endpoint while exactly one of them
// polls (FR-H2). An unknown target is a 404, not an empty list: the caller
// asked for a target amrelay does not have.
func (h *Handler) handleTargetAlerts(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	target := r.PathValue("target")
	alerts, failure := h.lookupAlerts(r.Context(), target)
	if failure != nil {
		switch {
		case failure.unknown:
			writeError(w, http.StatusNotFound, errTypeNotFound, "unknown target")
		case failure.refused:
			writeTooManyConcurrent(w)
		default:
			h.writeUpstreamError(w, failure.err)
		}
		return
	}
	data := make([]alertView, 0, len(alerts))
	for _, a := range alerts {
		data = append(data, newAlertView(a))
	}
	writeSuccess(w, data)
}

// newAlertView renders one alert for the snapshot endpoint.
func newAlertView(a alertmanager.Alert) alertView {
	view := alertView{
		Labels:            a.Labels,
		Annotations:       a.Annotations,
		StartsAt:          timePtr(a.StartsAt),
		EndsAt:            timePtr(a.EndsAt),
		GeneratorURL:      a.GeneratorURL,
		Fingerprint:       a.Fingerprint,
		SourceFingerprint: a.SourceFingerprint,
		SourceLabels:      a.SourceLabels,
		Status: alertStatusView{
			State:       a.Status.State,
			SilencedBy:  a.Status.SilencedBy,
			InhibitedBy: a.Status.InhibitedBy,
		},
	}
	if view.Labels == nil {
		view.Labels = map[string]string{}
	}
	if view.Annotations == nil {
		view.Annotations = map[string]string{}
	}
	if view.Status.SilencedBy == nil {
		view.Status.SilencedBy = []string{}
	}
	if view.Status.InhibitedBy == nil {
		view.Status.InhibitedBy = []string{}
	}
	return view
}
