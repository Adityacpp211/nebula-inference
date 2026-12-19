// Package lokiquery reads log lines from Loki for the control plane's
// deployment logs endpoint (docs/api.md, `nebula logs`). The control plane holds
// no Kubernetes access (docs/security-boundaries.md), so logs come from where
// Promtail already ships them, not from the pods.
package lokiquery

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Client queries one Loki.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// Line is one log line.
type Line struct {
	Time time.Time `json:"time"`
	Pod  string    `json:"pod,omitempty"`
	Line string    `json:"line"`
}

type response struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Stream map[string]string `json:"stream"`
			Values [][2]string       `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// Lines returns up to limit lines matching a LogQL stream selector in
// [start, end), oldest first, merged across streams.
func (c *Client) Lines(ctx context.Context, selector string, start, end time.Time, limit int) ([]Line, error) {
	if c == nil || c.BaseURL == "" {
		return nil, fmt.Errorf("loki: no URL configured")
	}
	v := url.Values{}
	v.Set("query", selector)
	v.Set("start", strconv.FormatInt(start.UnixNano(), 10))
	v.Set("end", strconv.FormatInt(end.UnixNano(), 10))
	v.Set("limit", strconv.Itoa(limit))
	v.Set("direction", "forward")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		strings.TrimRight(c.BaseURL, "/")+"/loki/api/v1/query_range?"+v.Encode(), http.NoBody)
	if err != nil {
		return nil, err
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("loki: HTTP %d", resp.StatusCode)
	}
	var body response
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("decoding the response: %w", err)
	}
	if body.Status != "success" {
		return nil, fmt.Errorf("loki: %s", body.Error)
	}
	var out []Line
	for _, s := range body.Data.Result {
		for _, v := range s.Values {
			ns, err := strconv.ParseInt(v[0], 10, 64)
			if err != nil {
				continue
			}
			out = append(out, Line{Time: time.Unix(0, ns).UTC(), Pod: s.Stream["pod"], Line: v[1]})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Time.Before(out[j].Time) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// Quote renders a LogQL string literal.
func Quote(s string) string { return strconv.Quote(s) }
