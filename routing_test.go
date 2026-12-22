package hbgo

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// recordingServer is a minimal node stub: it records submit bodies and serves
// the /primary + /api/v1/submit + /tx/status shapes the SDK consumes.
type recordingServer struct {
	primaryURL string
	notSelf    bool

	submitStatus int
	submitID     string
	submitCalls  atomic.Int32
	lastSubmit   map[string]any
}

func (s *recordingServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/primary", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"primary":     "primary-id",
			"primary_id":  "primary-id",
			"primary_url": s.primaryURL,
			"self":        "self-id",
			"self_url":    "http://self",
			"isSelf":      !s.notSelf,
		})
	})
	mux.HandleFunc("/api/v1/submit", func(w http.ResponseWriter, r *http.Request) {
		s.submitCalls.Add(1)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.lastSubmit = body
		if s.submitStatus != 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(s.submitStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":       "not_primary",
				"message":     "resubmit at the primary",
				"process":     body["process"],
				"primary":     "primary-id",
				"primary_id":  "primary-id",
				"primary_url": s.primaryURL,
				"self":        "self-id",
				"self_url":    "http://self",
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"msg_id": s.submitID, "ok": true, "queued": true})
	})
	mux.HandleFunc("/tx/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"msg_id": r.URL.Query().Get("id"), "status": "pending", "committed": false})
	})
	return mux
}

func TestSubmitRoutesToPrimary(t *testing.T) {
	primary := &recordingServer{submitID: strings.Repeat("aa", 32)}
	primarySrv := httptest.NewServer(primary.handler())
	defer primarySrv.Close()

	base := &recordingServer{notSelf: true, primaryURL: primarySrv.URL, submitID: "should-not-be-used"}
	baseSrv := httptest.NewServer(base.handler())
	defer baseSrv.Close()

	c := New(baseSrv.URL)
	defer c.Close()

	resp, err := c.Submit(context.Background(), &SubmitRequest{Process: "p", Data: "set k=v", Fee: 1})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if resp.ID != primary.submitID {
		t.Fatalf("id = %q, want %q", resp.ID, primary.submitID)
	}
	if primary.submitCalls.Load() != 1 {
		t.Fatalf("primary submit calls = %d, want 1", primary.submitCalls.Load())
	}
	if base.submitCalls.Load() != 0 {
		t.Fatalf("base submit calls = %d, want 0 (pre-resolved primary)", base.submitCalls.Load())
	}
	if rid, _ := primary.lastSubmit["request_id"].(string); rid == "" {
		t.Fatal("submit carried no request_id")
	}
}

func TestSubmitFollowsNotPrimaryOnceWithSameRequestID(t *testing.T) {
	primary := &recordingServer{submitID: strings.Repeat("bb", 32)}
	primarySrv := httptest.NewServer(primary.handler())
	defer primarySrv.Close()

	// /primary is unknown (404) so the SDK tries the base node first; the base
	// answers 421 and the SDK follows it exactly once with the SAME request id.
	base := &recordingServer{
		notSelf:      true,
		primaryURL:   primarySrv.URL,
		submitStatus: http.StatusMisdirectedRequest,
	}
	baseSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/primary" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		base.handler().ServeHTTP(w, r)
	}))
	defer baseSrv.Close()

	c := New(baseSrv.URL)
	defer c.Close()

	resp, err := c.Submit(context.Background(), &SubmitRequest{Process: "p", Data: "set k=v", Fee: 1})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if resp.ID != primary.submitID {
		t.Fatalf("id = %q, want %q", resp.ID, primary.submitID)
	}
	if base.submitCalls.Load() != 1 || primary.submitCalls.Load() != 1 {
		t.Fatalf("submit calls base=%d primary=%d, want 1/1", base.submitCalls.Load(), primary.submitCalls.Load())
	}
	baseRID, _ := base.lastSubmit["request_id"].(string)
	primaryRID, _ := primary.lastSubmit["request_id"].(string)
	if baseRID == "" || baseRID != primaryRID {
		t.Fatalf("request ids differ across the redirect: base=%q primary=%q", baseRID, primaryRID)
	}
}

func TestMothersWhoParsesWrapper(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"process":"p","primary":"n1","primary_id":"id1","mothers":[{"address":"n1","id":"id1","url":"https://n1","is_primary":true,"is_self":false,"applied":7,"granted":8}]}`))
	}))
	defer srv.Close()

	c := New(srv.URL)
	mothers, err := c.MothersWho(context.Background(), "p")
	if err != nil {
		t.Fatalf("mothers: %v", err)
	}
	if len(mothers) != 1 {
		t.Fatalf("mothers = %d, want 1 (wrapper not parsed)", len(mothers))
	}
	m := mothers[0]
	if m.URL != "https://n1" || m.ID != "id1" || !m.IsPrimary || m.Applied != 7 || m.Granted != 8 {
		t.Fatalf("mother = %+v", m)
	}
}

func TestSubmitResponseDecodesIDForms(t *testing.T) {
	cases := []struct {
		body string
		want string
	}{
		{`{"msg_id":"aabb"}`, "aabb"},
		{`{"id":"ccdd"}`, "ccdd"},
		{`{"id":[1,2,3]}`, "010203"},
	}
	for _, tc := range cases {
		var out SubmitResponse
		if err := json.Unmarshal([]byte(tc.body), &out); err != nil {
			t.Fatalf("%s: %v", tc.body, err)
		}
		if out.ID != tc.want {
			t.Fatalf("%s: id = %q, want %q", tc.body, out.ID, tc.want)
		}
	}
}

func TestSubmitWithRetryNeverResubmits(t *testing.T) {
	primary := &recordingServer{submitID: strings.Repeat("cc", 32)}
	primarySrv := httptest.NewServer(primary.handler())
	defer primarySrv.Close()

	base := &recordingServer{notSelf: true, primaryURL: primarySrv.URL}
	baseSrv := httptest.NewServer(base.handler())
	defer baseSrv.Close()

	c := New(baseSrv.URL)
	defer c.Close()

	id, committed, err := c.SubmitWithRetry(context.Background(),
		&SubmitRequest{Process: "p", Data: "set k=v", Fee: 1},
		WithTimeout(250*time.Millisecond), WithPollInterval(25*time.Millisecond))
	if err != nil {
		t.Fatalf("submit with retry: %v", err)
	}
	if committed {
		t.Fatal("reported committed from a pending status")
	}
	if id != primary.submitID {
		t.Fatalf("id = %q, want %q", id, primary.submitID)
	}
	if primary.submitCalls.Load() != 1 {
		t.Fatalf("submit calls = %d, want exactly 1 (retries must not resubmit)", primary.submitCalls.Load())
	}
}
