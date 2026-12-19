package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/adityasatwar321/nebula/packages/auth"
	"github.com/adityasatwar321/nebula/packages/httpx"
	"github.com/adityasatwar321/nebula/packages/k8sname"
	"github.com/adityasatwar321/nebula/packages/lokiquery"
	"github.com/adityasatwar321/nebula/packages/promquery"
)

// A deployment's metrics and logs (docs/api.md §5, `nebula metrics` and `nebula
// logs`), read from where the observability stack already keeps them. Metrics come
// only from series labelled with the deployment's id: a deployment name is unique
// only within an organization, and a name-labelled series could carry another
// tenant's numbers.

type metricSeries struct {
	Unit   string            `json:"unit"`
	Points []promquery.Point `json:"points"`
}

type metricsResponse struct {
	DeploymentID string                  `json:"deployment_id"`
	Deployment   string                  `json:"deployment"`
	Window       string                  `json:"window"`
	Step         string                  `json:"step"`
	Replicas     map[string]int32        `json:"replicas"`
	Series       map[string]metricSeries `json:"series"`
}

func unavailable(what, code string) *httpx.APIError {
	return &httpx.APIError{Status: http.StatusServiceUnavailable, Type: httpx.TypeServiceUnavailable, Code: code,
		Message: what + " is not configured on this control plane"}
}

func (a *API) deploymentMetrics(w http.ResponseWriter, r *http.Request) error {
	if a.Config.Telemetry.PrometheusURL == "" {
		return unavailable("Prometheus", "metrics_unavailable")
	}
	ident := auth.MustFromContext(r.Context())
	id, err := pathUUID(r, "deployment_id", "deployment")
	if err != nil {
		return err
	}
	window := time.Hour
	if v := r.URL.Query().Get("window"); v != "" {
		if window, err = time.ParseDuration(v); err != nil || window < 5*time.Minute || window > 7*24*time.Hour {
			return httpx.ErrInvalidRequest("window must be a duration between 5m and 168h, e.g. 1h", "invalid_value", "window")
		}
	}
	d, err := a.Store.Deployments.Get(r.Context(), a.Store.Pool(), ident.OrgID, id)
	if err != nil {
		return storeError(err, "deployment")
	}
	// Sixty points across the window, never finer than Prometheus scrapes.
	step := max((window / 60).Truncate(time.Second), 15*time.Second)
	rate := promquery.Duration(max(2*step, time.Minute), time.Minute)
	sel := fmt.Sprintf(`deployment_id=%q`, id.String())
	queries := map[string]struct{ unit, q string }{
		"requests_per_second": {"req/s", `sum(rate(nebula_requests_total{` + sel + `}[` + rate + `]))`},
		"error_ratio": {"ratio", `sum(rate(nebula_requests_total{` + sel + `, status_class="5xx"}[` + rate + `])) / ` +
			`sum(rate(nebula_requests_total{` + sel + `}[` + rate + `]))`},
		"latency_p50_ms": {"ms", `1000 * histogram_quantile(0.5, sum by (le) (rate(nebula_request_duration_seconds_bucket{` +
			sel + `}[` + rate + `])))`},
		"latency_p95_ms": {"ms", `1000 * histogram_quantile(0.95, sum by (le) (rate(nebula_request_duration_seconds_bucket{` +
			sel + `}[` + rate + `])))`},
		"queue_wait_p95_ms": {"ms", `1000 * histogram_quantile(0.95, sum by (le) (rate(nebula_queue_wait_seconds_bucket{` +
			sel + `}[` + rate + `])))`},
	}
	client := &promquery.Client{BaseURL: a.Config.Telemetry.PrometheusURL, HTTP: &http.Client{Timeout: 10 * time.Second}}
	end := time.Now().UTC()
	resp := metricsResponse{DeploymentID: id.String(), Deployment: d.Name, Window: window.String(), Step: step.String(),
		Replicas: map[string]int32{"desired": d.DesiredReplicas, "ready": d.ReadyReplicas},
		Series:   map[string]metricSeries{}}
	for name, s := range queries {
		pts, err := client.Range(r.Context(), s.q, end.Add(-window), end, step)
		if err != nil {
			return &httpx.APIError{Status: http.StatusBadGateway, Type: httpx.TypeUpstream, Code: "metrics_unavailable",
				Message: "Prometheus did not answer; try again shortly"}
		}
		resp.Series[name] = metricSeries{Unit: s.unit, Points: pts}
	}
	a.write(w, r, http.StatusOK, resp)
	return nil
}

type logsResponse struct {
	Deployment string           `json:"deployment"`
	Data       []lokiquery.Line `json:"data"`
}

// deploymentLogs returns a deployment's worker log lines from Loki; with
// follow=true it streams new lines as server-sent events until the client goes.
func (a *API) deploymentLogs(w http.ResponseWriter, r *http.Request) error {
	if a.Config.Telemetry.LokiURL == "" {
		return unavailable("Loki", "logs_unavailable")
	}
	ident := auth.MustFromContext(r.Context())
	id, err := pathUUID(r, "deployment_id", "deployment")
	if err != nil {
		return err
	}
	q := r.URL.Query()
	since := 10 * time.Minute
	if v := q.Get("since"); v != "" {
		if since, err = time.ParseDuration(v); err != nil || since <= 0 || since > 7*24*time.Hour {
			return httpx.ErrInvalidRequest("since must be a positive duration up to 168h, e.g. 10m", "invalid_value", "since")
		}
	}
	limit := 500
	ctx := r.Context()
	d, err := a.Store.Deployments.Get(ctx, a.Store.Pool(), ident.OrgID, id)
	if err != nil {
		return storeError(err, "deployment")
	}
	org, err := a.Store.Organizations.Get(ctx, a.Store.Pool(), ident.OrgID)
	if err != nil {
		return httpx.ErrInternal(err)
	}
	// The deployment's own pods only: the object name is unique per organization
	// and deployment, and the selector is anchored to it.
	selector := fmt.Sprintf(`{namespace=%s, container="worker", pod=~%s}`,
		lokiquery.Quote(a.Config.Kube.WorkloadNamespace),
		lokiquery.Quote(k8sname.ObjectName(org.Slug, d.Name)+"-[a-z0-9]+-[a-z0-9]+"))
	client := &lokiquery.Client{BaseURL: a.Config.Telemetry.LokiURL, HTTP: &http.Client{Timeout: 10 * time.Second}}
	end := time.Now().UTC()
	lines, err := client.Lines(ctx, selector, end.Add(-since), end, limit)
	if err != nil {
		return &httpx.APIError{Status: http.StatusBadGateway, Type: httpx.TypeUpstream, Code: "logs_unavailable",
			Message: "Loki did not answer; try again shortly"}
	}
	if lines == nil {
		lines = []lokiquery.Line{}
	}
	if q.Get("follow") != "true" {
		a.write(w, r, http.StatusOK, logsResponse{Deployment: d.Name, Data: lines})
		return nil
	}
	return a.followLogs(ctx, w, client, selector, lines, end)
}

// followLogs streams lines as server-sent events: the backlog, then whatever
// arrives, polled every two seconds, with a keep-alive comment so an idle stream is
// not cut by a proxy.
func (a *API) followLogs(ctx context.Context, w http.ResponseWriter, client *lokiquery.Client, selector string,
	backlog []lokiquery.Line, from time.Time) error {
	// The server's write timeout would end the stream after a minute; each flush
	// extends the deadline instead. ResponseController reaches through the
	// middleware's response-writer wrappers.
	rc := http.NewResponseController(w)
	flush := func() {
		_ = rc.SetWriteDeadline(time.Now().Add(30 * time.Second))
		_ = rc.Flush()
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	send := func(l lokiquery.Line) {
		b, _ := json.Marshal(l)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
	}
	last := from
	for _, l := range backlog {
		send(l)
		if l.Time.After(last) {
			last = l.Time
		}
	}
	flush()
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	idle := 0
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		now := time.Now().UTC()
		lines, err := client.Lines(ctx, selector, last.Add(time.Nanosecond), now, 500)
		if err != nil {
			_, _ = fmt.Fprintf(w, ": loki unavailable, retrying\n\n")
			flush()
			continue
		}
		for _, l := range lines {
			send(l)
			if l.Time.After(last) {
				last = l.Time
			}
		}
		if len(lines) == 0 {
			if idle++; idle%7 == 0 {
				_, _ = fmt.Fprintf(w, ": keep-alive\n\n")
			}
		} else {
			idle = 0
		}
		flush()
	}
}

// listNodes is the cluster inventory the controller keeps, for capacity questions.
func (a *API) listNodes(w http.ResponseWriter, r *http.Request) error {
	nodes, err := a.Store.Nodes.ListPresent(r.Context(), a.Store.Pool())
	if err != nil {
		return httpx.ErrInternal(err)
	}
	out := make([]any, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, n)
	}
	a.write(w, r, http.StatusOK, map[string]any{"data": out})
	return nil
}
