package lokiquery_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/adityasatwar321/nebula/packages/lokiquery"
)

// Streams are merged, oldest first, and capped at the limit.
func TestLinesMergeStreams(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/loki/api/v1/query_range" || r.URL.Query().Get("direction") != "forward" {
			http.Error(w, "unexpected", 400)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{
			"resultType": "streams", "result": []any{
				map[string]any{"stream": map[string]string{"pod": "a"}, "values": [][2]string{{"3000", "third"}, {"1000", "first"}}},
				map[string]any{"stream": map[string]string{"pod": "b"}, "values": [][2]string{{"2000", "second"}, {"4000", "fourth"}}},
			}}})
	}))
	defer srv.Close()
	got, err := (&lokiquery.Client{BaseURL: srv.URL}).Lines(context.Background(), `{pod="x"}`, time.Unix(0, 0), time.Unix(10, 0), 3)
	if err != nil || len(got) != 3 || got[0].Line != "first" || got[1].Pod != "b" || got[2].Line != "third" {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestErrors(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(500)
	}))
	defer srv.Close()
	if _, err := (&lokiquery.Client{BaseURL: srv.URL}).Lines(context.Background(), "{}", time.Now(), time.Now(), 1); err == nil {
		t.Error("a 500 must be an error")
	}
	if _, err := (&lokiquery.Client{}).Lines(context.Background(), "{}", time.Now(), time.Now(), 1); err == nil {
		t.Error("no URL must be an error")
	}
}
