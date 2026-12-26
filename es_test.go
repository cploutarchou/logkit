package logkit

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// esServer stands in for Elasticsearch and keeps the documents it accepts.
type esServer struct {
	*httptest.Server
	mu       sync.Mutex
	requests int
	docs     [][]byte
	auth     string
}

// newESServer starts a server that answers its nth request (from 1) with status(n).
func newESServer(t *testing.T, start func(http.Handler) *httptest.Server, status func(n int) int) *esServer {
	t.Helper()
	s := &esServer{}
	s.Server = start(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.requests++
		s.auth = r.Header.Get("Authorization")
		code := status(s.requests)
		if code < 300 {
			if r.URL.Path == "/_bulk" { // an action line, then the document
				for i, line := range bytes.Split(bytes.TrimSpace(body), []byte("\n")) {
					if i%2 == 1 {
						s.docs = append(s.docs, line)
					}
				}
			} else {
				s.docs = append(s.docs, body)
			}
		}
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = io.WriteString(w, `{"errors":false,"items":[]}`)
	}))
	t.Cleanup(s.Close)
	return s
}

func always(code int) func(int) int { return func(int) int { return code } }

func (s *esServer) received() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]byte(nil), s.docs...)
}

func (s *esServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

func (s *esServer) lastAuth() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.auth
}

func failOnError(t *testing.T) func(error) {
	return func(err error) { t.Errorf("OnError: %v", err) }
}

func TestElasticHook_Close_SendsQueuedEntries(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := newESServer(t, httptest.NewServer, always(200))
			h := NewElasticHook(srv.URL + "/logs/_doc")
			h.UseBulk = bulk
			h.OnError = failOnError(t)
			for i := 0; i < 200; i++ {
				if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			if got := len(srv.received()); got != 200 {
				t.Fatalf("%d of 200 entries arrived", got)
			}
		})
	}
}

func TestElasticHook_RetrySendsTheEntryAgain(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := newESServer(t, httptest.NewServer, func(n int) int {
				if n == 1 {
					return http.StatusTooManyRequests
				}
				return http.StatusOK
			})
			h := NewElasticHook(srv.URL + "/logs/_doc")
			h.UseBulk, h.RetryWaitMin = bulk, time.Millisecond
			h.OnError = failOnError(t)
			if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
				t.Fatal(err)
			}
			if !bulk {
				eventually(t, "the entry is sent again", func() bool { return srv.count() == 2 })
			}
			h.Close()
			if docs := srv.received(); len(docs) != 1 || !json.Valid(docs[0]) {
				t.Fatalf("want the entry once, got %q", docs)
			}
		})
	}
}

func TestElasticHook_ReportsEntriesItCannotDeliver(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := newESServer(t, httptest.NewServer, always(http.StatusTooManyRequests))
			h := NewElasticHook(srv.URL + "/logs/_doc")
			h.UseBulk, h.RetryWaitMin, h.RetryWaitMax = bulk, time.Millisecond, time.Millisecond
			var reported atomic.Int64
			h.OnError = func(error) { reported.Add(1) }
			_ = h.Fire(context.Background(), &Entry{Message: "x"})
			if !bulk {
				eventually(t, "all attempts are used up", func() bool { return srv.count() == 3 })
				time.Sleep(20 * time.Millisecond)
			}
			h.Close()
			if reported.Load() == 0 {
				t.Fatal("the entry was lost without calling OnError")
			}
		})
	}
}

// trusting returns a TLS config that accepts the test server's certificate.
func trusting(srv *esServer) *tls.Config {
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	return &tls.Config{RootCAs: pool}
}

func TestElasticHook_TLSConfig(t *testing.T) {
	srv := newESServer(t, httptest.NewTLSServer, always(200))
	h := NewElasticHook(srv.URL + "/logs/_doc")
	h.TLSConfig = trusting(srv)
	h.OnError = failOnError(t)
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	h.Close()
	if got := len(srv.received()); got != 1 {
		t.Fatalf("%d of 1 entries arrived", got)
	}
}

func TestElasticHook_WithoutIndex_KeepsLoginAndTLS(t *testing.T) {
	srv := newESServer(t, httptest.NewTLSServer, always(200))
	h := NewElasticHook(srv.URL)
	h.TLSConfig = trusting(srv)
	h.BearerToken = "test-token"
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Fatal(err)
	}
	if got := srv.lastAuth(); got != "Bearer test-token" {
		t.Fatalf("Authorization = %q", got)
	}
}

func TestElasticHook_FireAfterClose(t *testing.T) {
	srv := newESServer(t, httptest.NewServer, always(200))
	for name, used := range map[string]bool{"used": true, "never used": false} {
		t.Run(name, func(t *testing.T) {
			h := NewElasticHook(srv.URL + "/logs/_doc")
			if used {
				_ = h.Fire(context.Background(), &Entry{Message: "x"})
			}
			h.Close()
			h.Close() // closing again is harmless
			if err := h.Fire(context.Background(), &Entry{Message: "late"}); err == nil {
				t.Fatal("an entry logged after Close was lost without an error")
			}
		})
	}
}

func TestElasticHook_BadConfigIsReportedEveryTime(t *testing.T) {
	h := NewElasticHook("http://localhost:9200/logs/_doc")
	h.CloudID = "can't be combined with an address"
	defer h.Close()
	for i := 1; i <= 2; i++ {
		if err := h.Fire(context.Background(), &Entry{Message: "x"}); err == nil {
			t.Fatalf("entry %d was lost without an error", i)
		}
	}
}

func TestElasticHook_WithoutConstructor(t *testing.T) {
	srv := newESServer(t, httptest.NewServer, always(200))
	h := &ElasticHook{Addresses: []string{srv.URL}, Index: "logs", OnError: failOnError(t)}
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Fatal(err)
	}
	h.Close()
	if docs := srv.received(); len(docs) != 1 || !json.Valid(docs[0]) {
		t.Fatalf("want one JSON document, got %q", docs)
	}
}

func TestElasticHook_BulkWorkersSendInParallel(t *testing.T) {
	const workers = 3
	var active, peak atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := active.Add(1)
		defer active.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		for i := 0; i < 200 && peak.Load() < workers; i++ { // wait for the others to arrive
			time.Sleep(time.Millisecond)
		}
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		_, _ = io.WriteString(w, `{}`)
	}))
	defer srv.Close()
	h := NewElasticHook(srv.URL + "/logs/_doc")
	h.BulkWorkers, h.FlushActions = workers, 1
	for i := 0; i < workers; i++ {
		_ = h.Fire(context.Background(), &Entry{Message: "x"})
	}
	h.Close()
	if peak.Load() != workers {
		t.Fatalf("BulkWorkers = %d, but at most %d requests ran at once", workers, peak.Load())
	}
}

func TestLegacyElasticHook_DefaultFormatter(t *testing.T) {
	srv := newESServer(t, httptest.NewServer, always(200))
	h := &LegacyElasticHook{Endpoint: srv.URL + "/ingest"}
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Fatal(err)
	}
	if docs := srv.received(); len(docs) != 1 || !json.Valid(docs[0]) {
		t.Fatalf("want one JSON document, got %q", docs)
	}
}

func TestLegacyElasticHook_RetrySendsTheEntryAgain(t *testing.T) {
	// A retry on a new connection behaves differently from one on a reused connection.
	for name, keepAlive := range map[string]bool{"reused connection": true, "new connection": false} {
		t.Run(name, func(t *testing.T) {
			srv := newESServer(t, httptest.NewServer, func(n int) int {
				if n < 3 {
					return http.StatusServiceUnavailable
				}
				return http.StatusCreated
			})
			srv.Config.SetKeepAlivesEnabled(keepAlive)
			h := &LegacyElasticHook{Endpoint: srv.URL + "/ingest", Formatter: JSONFormatter{}, RetryMax: 2, RetryWaitMin: time.Millisecond}
			if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
				t.Fatal(err)
			}
			if docs := srv.received(); len(docs) != 1 || !json.Valid(docs[0]) {
				t.Fatalf("want the entry once, got %q", docs)
			}
		})
	}
}

func TestLegacyElasticHook_LeavesCallersClientAlone(t *testing.T) {
	srv := newESServer(t, httptest.NewTLSServer, always(200))
	shared := &http.Client{Transport: &http.Transport{}}
	h := &LegacyElasticHook{Endpoint: srv.URL, Formatter: JSONFormatter{}, Client: shared, TLSConfig: trusting(srv)}
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Fatal(err)
	}
	if _, err := shared.Get(srv.URL); err == nil {
		t.Fatal("the hook's TLS settings leaked into the caller's client")
	}
}

func TestElasticHook_SendsEachHeaderOnce(t *testing.T) {
	got := make(chan []string, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Header.Values("X-Tenant")
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		_, _ = io.WriteString(w, `{}`)
	}))
	defer srv.Close()
	h := NewElasticHook(srv.URL + "/logs/_doc")
	h.Header = map[string]string{"X-Tenant": "a"}
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	h.Close()
	if values := receive(t, got); len(values) != 1 || values[0] != "a" {
		t.Fatalf("X-Tenant = %q, want it once", values)
	}
}

func TestElasticHook_Close_GivesUpOnASilentServer(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
			defer srv.Close()
			defer close(release)
			h := NewElasticHook(srv.URL + "/logs/_doc")
			h.UseBulk, h.AutoCreateIndex, h.CloseTimeout = bulk, true, 50*time.Millisecond
			h.FlushActions = 1
			var reported, drops atomic.Int64
			h.OnError = func(error) { reported.Add(1) }
			h.OnDrop = func(*Entry) { drops.Add(1); time.Sleep(20 * time.Microsecond) }
			const n = 500
			for i := 0; i < n; i++ {
				_ = h.Fire(context.Background(), &Entry{Message: "x"})
			}
			start := time.Now()
			h.Close()
			if took := time.Since(start); took > 2*time.Second {
				t.Errorf("Close took %v", took)
			}
			if reported.Load() == 0 {
				t.Error("the loss was not reported")
			}
			if drops.Load() != n-1 { // all but the one that was on its way
				t.Errorf("OnDrop got %d of the %d entries that were left", drops.Load(), n-1)
			}
		})
	}
}

func TestBackoff(t *testing.T) {
	const ms = time.Millisecond
	for _, tt := range []struct {
		attempt        int
		min, max, want time.Duration
	}{
		{0, 100 * ms, 500 * ms, 100 * ms},
		{2, 100 * ms, 500 * ms, 400 * ms},
		{3, 100 * ms, 500 * ms, 500 * ms},
		{1000, 100 * ms, 500 * ms, 500 * ms},
		{0, 0, 0, 200 * ms}, // the defaults
		{9, 0, 0, 2000 * ms},
		{0, 0, 50 * ms, 50 * ms}, // only one is set, and it goes beyond the other's default
		{0, 5000 * ms, 0, 5000 * ms},
	} {
		if got := backoff(tt.attempt, tt.min, tt.max); got != tt.want {
			t.Errorf("backoff(%d, %v, %v) = %v, want %v", tt.attempt, tt.min, tt.max, got, tt.want)
		}
	}
}

func TestElasticHook_LoginInURL(t *testing.T) {
	srv := newESServer(t, httptest.NewServer, always(200))
	h := NewElasticHook(strings.Replace(srv.URL, "http://", "http://user:test-password@", 1) + "/logs/_doc")
	h.OnError = failOnError(t)
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	h.Close()
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:test-password"))
	if got := srv.lastAuth(); got != want {
		t.Fatalf("Authorization = %q, want %q", got, want)
	}
}

func TestElasticHook_ExtraMeta(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			got := make(chan string, 10)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				action, _, _ := strings.Cut(readAll(r.Body), "\n")
				got <- r.URL.String() + " " + action
				w.Header().Set("X-Elastic-Product", "Elasticsearch")
				_, _ = io.WriteString(w, `{}`)
			}))
			defer srv.Close()
			h := NewElasticHook(srv.URL + "/logs/_doc")
			h.UseBulk, h.FlushInterval = bulk, 10*time.Millisecond
			defer h.Close()
			h.ExtraMetaFn = func(*Entry) map[string]any {
				return map[string]any{"_id": "id-1", "routing": "r-1", "require_alias": true}
			}
			_ = h.Fire(context.Background(), &Entry{Message: "x"})
			if req := receive(t, got); !strings.Contains(req, "id-1") || !strings.Contains(req, "r-1") || !strings.Contains(req, "require_alias") {
				t.Fatalf("some of the metadata was left out: %s", req)
			}
		})
	}
}

// receive returns the next value from ch, or fails the test if none arrives.
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("no request arrived")
		panic("unreachable")
	}
}

func readAll(r io.Reader) string {
	b, _ := io.ReadAll(r)
	return string(b)
}

func TestElasticHook_DocumentIDs(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			var got []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				lines := strings.Split(readAll(r.Body), "\n")
				for i := 0; i+1 < len(lines); i += 2 {
					var action struct {
						Index struct {
							ID string `json:"_id"`
						}
					}
					if err := json.Unmarshal([]byte(lines[i]), &action); err != nil {
						t.Error(err)
					}
					got = append(got, action.Index.ID)
				}
				w.Header().Set("X-Elastic-Product", "Elasticsearch")
				_, _ = io.WriteString(w, `{}`)
			}))
			defer srv.Close()
			h := NewElasticHook(srv.URL + "/prefix/logs/_doc")
			h.UseBulk, h.OnError = bulk, failOnError(t)
			id := make([]byte, 0, 20) // used again for each entry
			h.ExtraMetaFn = func(e *Entry) map[string]any {
				id = append(id[:0], e.Message...)
				return map[string]any{"_id": json.RawMessage(id)}
			}
			want := []string{"order#1", "order?2", "a/b", "50%", "ü 1"}
			for _, id := range want {
				if err := h.Fire(context.Background(), &Entry{Message: strconv.Quote(id)}); err != nil {
					t.Fatal(err)
				}
			}
			h.Close()
			if !reflect.DeepEqual(got, want) {
				t.Errorf("documents were stored as %q, want %q", got, want)
			}
		})
	}
}

func TestElasticHook_UnansweredRequest(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var requests atomic.Int64
			release := make(chan struct{})
			got := make(chan string, 10)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) == 1 {
					<-release
					return
				}
				got <- readAll(r.Body)
				w.Header().Set("X-Elastic-Product", "Elasticsearch")
				_, _ = io.WriteString(w, `{}`)
			}))
			defer srv.Close()
			defer close(release)
			h := NewElasticHook(srv.URL + "/logs/_doc")
			h.UseBulk, h.FlushActions, h.OnError = bulk, 1, failOnError(t)
			h.RequestTimeout, h.RetryWaitMin = 50*time.Millisecond, time.Millisecond
			defer h.Close()
			_ = h.Fire(context.Background(), &Entry{Message: "sent again"})
			if body := receive(t, got); !strings.Contains(body, "sent again") {
				t.Fatalf("got %q", body)
			}
		})
	}
}

// freeAddr returns a local address that nothing listens on yet.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// startLater starts the server on addr after a short while, like one that is restarting.
func startLater(t *testing.T, addr string) func(http.Handler) *httptest.Server {
	return func(handler http.Handler) *httptest.Server {
		srv := httptest.NewUnstartedServer(handler)
		srv.Listener.Close()
		started := make(chan struct{})
		go func() {
			defer close(started)
			time.Sleep(50 * time.Millisecond)
			ln, err := net.Listen("tcp", addr)
			if err != nil {
				t.Error(err)
				return
			}
			srv.Listener = ln
			srv.Start()
		}()
		t.Cleanup(func() { <-started })
		return srv
	}
}

func TestElasticHook_ServerRestarts(t *testing.T) {
	addr := freeAddr(t)
	srv := newESServer(t, startLater(t, addr), always(200))
	h := NewElasticHook("http://" + addr + "/logs/_doc")
	h.RetryMax, h.RetryWaitMin, h.RetryWaitMax = 100, 10*time.Millisecond, 10*time.Millisecond
	h.OnError = failOnError(t)
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	h.Close()
	if got := len(srv.received()); got != 1 {
		t.Fatalf("%d of 1 entries arrived", got)
	}
}

func TestLegacyElasticHook_ServerRestarts(t *testing.T) {
	addr := freeAddr(t)
	srv := newESServer(t, startLater(t, addr), always(200))
	h := &LegacyElasticHook{Endpoint: "http://" + addr, RetryMax: 100, RetryWaitMin: 10 * time.Millisecond, RetryWaitMax: 10 * time.Millisecond}
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Fatal(err)
	}
	if got := len(srv.received()); got != 1 {
		t.Fatalf("%d of 1 entries arrived", got)
	}
}

func TestElasticHook_RetryMaxIsTheLimit(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := newESServer(t, httptest.NewServer, always(http.StatusServiceUnavailable))
			h := NewElasticHook(srv.URL + "/logs/_doc")
			h.UseBulk, h.FlushActions, h.RetryMax, h.RetryWaitMin = bulk, 1, 3, time.Millisecond
			defer h.Close()
			failed := make(chan error, 10)
			h.OnError = func(err error) { failed <- err }
			_ = h.Fire(context.Background(), &Entry{Message: "x"})
			receive(t, failed)
			if srv.count() != 4 {
				t.Fatalf("RetryMax = 3 allows 4 requests, the server got %d", srv.count())
			}
		})
	}
}

// esScript answers requests with the given functions, one after the other. It records the
// method and path of each request.
func esScript(t *testing.T, steps ...func(w http.ResponseWriter, body string)) (url string, requests func() []string) {
	t.Helper()
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := readAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		if len(seen) >= len(steps) {
			t.Errorf("unexpected request: %s %s %s", r.Method, r.URL.Path, body)
			return
		}
		step := steps[len(seen)]
		seen = append(seen, r.Method+" "+r.URL.Path)
		step(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}
}

func reply(code int, text string) func(http.ResponseWriter, string) {
	return func(w http.ResponseWriter, _ string) {
		w.WriteHeader(code)
		_, _ = io.WriteString(w, text)
	}
}

func TestElasticHook_BrokenBulkReply(t *testing.T) {
	url, _ := esScript(t, reply(200, `{"errors":true,"items":[{"ind`)) // and no second request
	h := NewElasticHook(url + "/logs/_doc")
	var reported atomic.Int64
	h.OnError = func(error) { reported.Add(1) }
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	h.Close()
	if reported.Load() != 1 {
		t.Fatalf("OnError was called %d times", reported.Load())
	}
}

func TestElasticHook_SendsBusyEntriesAgain(t *testing.T) {
	var second string
	url, _ := esScript(t,
		reply(200, `{"errors":true,"items":[{"index":{"status":201}},{"index":{"status":429}},{"index":{"status":400}}]}`),
		func(w http.ResponseWriter, body string) {
			second = body
			reply(200, `{"errors":false,"items":[{"index":{"status":201}}]}`)(w, body)
		})
	h := NewElasticHook(url + "/logs/_doc")
	h.RetryWaitMin = time.Millisecond
	var reported []string
	h.OnError = func(err error) { reported = append(reported, err.Error()) }
	for _, msg := range []string{"stored", "busy", "invalid"} {
		_ = h.Fire(context.Background(), &Entry{Message: msg})
	}
	h.Close()
	if !strings.Contains(second, "busy") || strings.Contains(second, "stored") || strings.Contains(second, "invalid") {
		t.Errorf("only the busy entry should be sent again, got %s", second)
	}
	if len(reported) != 1 || !strings.Contains(reported[0], "1/3 failed") {
		t.Errorf("want one report about the invalid entry, got %q", reported)
	}
}

func TestElasticHook_AutoCreateIndex(t *testing.T) {
	stored := reply(200, `{"errors":false,"items":[]}`)
	for name, tt := range map[string]struct {
		steps  []func(http.ResponseWriter, string)
		want   []string
		errors int64
	}{
		"exists": {
			steps: []func(http.ResponseWriter, string){reply(200, ""), stored},
			want:  []string{"HEAD /logs", "POST /_bulk"},
		},
		"not ready at first": {
			steps: []func(http.ResponseWriter, string){reply(503, ""), reply(404, ""), reply(200, "{}"), stored},
			want:  []string{"HEAD /logs", "HEAD /logs", "PUT /logs", "POST /_bulk"},
		},
		"created by another process": {
			steps: []func(http.ResponseWriter, string){reply(404, ""), reply(400, `{"error":{"type":"resource_already_exists_exception"}}`), stored},
			want:  []string{"HEAD /logs", "PUT /logs", "POST /_bulk"},
		},
		"not allowed": { // report it once, and still send the entries
			steps:  []func(http.ResponseWriter, string){reply(403, ""), stored},
			want:   []string{"HEAD /logs", "POST /_bulk"},
			errors: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			url, requests := esScript(t, tt.steps...)
			h := NewElasticHook(url + "/logs/_doc")
			h.AutoCreateIndex, h.RetryWaitMin = true, time.Millisecond
			var reported atomic.Int64
			h.OnError = func(error) { reported.Add(1) }
			_ = h.Fire(context.Background(), &Entry{Message: "x"})
			h.Close()
			if got := requests(); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("requests = %v, want %v", got, tt.want)
			}
			if reported.Load() != tt.errors {
				t.Errorf("OnError was called %d times, want %d", reported.Load(), tt.errors)
			}
		})
	}
}

// indentedJSON formats an entry on several lines, and always in the same buffer.
type indentedJSON struct{ buf *bytes.Buffer }

func (f indentedJSON) ContentType() string { return "application/json" }

func (f indentedJSON) Format(e *Entry) ([]byte, error) {
	if e.Message == "" {
		return []byte("not JSON"), nil
	}
	f.buf.Reset()
	fmt.Fprintf(f.buf, "{\n  \"message\": %q\n}\n", e.Message)
	return f.buf.Bytes(), nil
}

func TestElasticHook_OneBadEntryDoesNotBreakOthers(t *testing.T) {
	srv := newESServer(t, httptest.NewServer, always(200))
	h := NewElasticHook(srv.URL + "/logs/_doc")
	h.Formatter, h.OnError = indentedJSON{&bytes.Buffer{}}, failOnError(t)
	h.ExtraMetaFn = func(e *Entry) map[string]any {
		if e.Message == "bad metadata" {
			return map[string]any{"version": math.NaN()}
		}
		return nil
	}
	for _, msg := range []string{"", "bad metadata"} {
		if err := h.Fire(context.Background(), &Entry{Message: msg}); err == nil {
			t.Errorf("%q was accepted", msg)
		}
	}
	for _, msg := range []string{"one", "two"} {
		if err := h.Fire(context.Background(), &Entry{Message: msg}); err != nil {
			t.Error(err)
		}
	}
	h.Close()
	if got := string(bytes.Join(srv.received(), []byte(" "))); got != `{"message":"one"} {"message":"two"}` {
		t.Fatalf("got %s", got)
	}
}

func TestElasticHook_WithoutIndex_OptionsAndClose(t *testing.T) {
	srv := newESServer(t, httptest.NewServer, func(n int) int {
		if n == 1 {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	h := NewElasticHook(srv.URL)
	h.RetryMax, h.RetryWaitMin = 1, time.Millisecond
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Errorf("RetryMax was ignored: %v", err)
	}
	h.Close()
	if err := h.Fire(context.Background(), &Entry{Message: "late"}); err == nil {
		t.Error("the hook still sends after Close")
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestElasticHook_WrappedDefaultTransport(t *testing.T) {
	original := http.DefaultTransport
	var used atomic.Int64
	http.DefaultTransport = roundTripper(func(r *http.Request) (*http.Response, error) {
		used.Add(1)
		return original.RoundTrip(r)
	})
	defer func() { http.DefaultTransport = original }()
	srv := newESServer(t, httptest.NewServer, always(200))
	h := NewElasticHook(srv.URL + "/logs/_doc")
	h.OnError = failOnError(t)
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Fatal(err)
	}
	h.Close()
	if len(srv.received()) != 1 || used.Load() == 0 {
		t.Fatalf("%d of 1 entries arrived, %d requests went through the program's transport", len(srv.received()), used.Load())
	}
}

func TestLegacyElasticHook_Redirects(t *testing.T) {
	for code, delivered := range map[int]bool{301: false, 302: false, 303: false, 307: true, 308: true} {
		srv := newESServer(t, httptest.NewServer, always(200))
		redirect := httptest.NewServer(http.RedirectHandler(srv.URL, code))
		h := &LegacyElasticHook{Endpoint: redirect.URL}
		err := h.Fire(context.Background(), &Entry{Message: "x"})
		if got := len(srv.received()) == 1 && len(srv.received()[0]) > 0; got != delivered || (err == nil) != delivered {
			t.Errorf("redirect with %d: arrived = %v, err = %v", code, got, err)
		}
		redirect.Close()
	}
}

func TestLegacyElasticHook_TLSOptions(t *testing.T) {
	srv := newESServer(t, httptest.NewTLSServer, always(200))
	h := &LegacyElasticHook{Endpoint: srv.URL, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12}, InsecureSkipVerify: true}
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Errorf("InsecureSkipVerify was ignored next to TLSConfig: %v", err)
	}
	custom := &http.Client{Transport: roundTripper(http.DefaultTransport.RoundTrip)}
	h = &LegacyElasticHook{Endpoint: srv.URL, Client: custom, TLSConfig: trusting(srv)}
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err == nil || !strings.Contains(err.Error(), "custom Transport") {
		t.Errorf("want an error that says the TLS settings can't be used, got %v", err)
	}
}

func TestLegacyElasticHook_ContentTypeHeader(t *testing.T) {
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got <- r.Header.Get("Content-Type") }))
	defer srv.Close()
	h := &LegacyElasticHook{Endpoint: srv.URL, Header: http.Header{"Content-Type": {"application/vnd.custom+json"}}}
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Fatal(err)
	}
	if ct := receive(t, got); ct != "application/vnd.custom+json" {
		t.Fatalf("Content-Type = %q", ct)
	}
}

func TestIsTransient(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{&statusError{code: 429}, true},
		{&statusError{code: 401}, true},
		{&statusError{code: 403}, false},
		{&statusError{code: 400}, false},
		{context.Canceled, false},
		{context.DeadlineExceeded, true},
		{io.EOF, true},
		{&net.OpError{Op: "dial", Err: errors.New("connection refused")}, true},
		{errors.New("http2: server sent GOAWAY and closed the connection"), true},
		{fmt.Errorf("schema: %w", permanentError{io.EOF}), false},
		{errors.New("the client noticed that the server is not Elasticsearch and we do not support this unknown product"), false},
		{&tls.CertificateVerificationError{Err: errors.New("unknown authority")}, false},
	} {
		if got := isTransient(tt.err); got != tt.want {
			t.Errorf("isTransient(%v) = %v", tt.err, got)
		}
	}
}

func TestElasticHook_Close_CutsRetryPauseShort(t *testing.T) {
	addr := freeAddr(t)
	h := NewElasticHook("http://" + addr + "/logs/_doc")
	h.FlushActions, h.RetryWaitMin, h.RetryWaitMax = 1, time.Hour, time.Hour
	h.OnError = failOnError(t)
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	time.Sleep(50 * time.Millisecond) // the first attempt fails, because nothing listens there
	srv := newESServer(t, func(handler http.Handler) *httptest.Server {
		srv := httptest.NewUnstartedServer(handler)
		srv.Listener.Close()
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		srv.Listener = ln
		srv.Start()
		return srv
	}, always(200))
	h.Close()
	if got := len(srv.received()); got != 1 {
		t.Fatalf("Elasticsearch was up during Close, but %d of 1 entries arrived", got)
	}
}

func TestElasticHook_SkipsDeadAddresses(t *testing.T) {
	srv := newESServer(t, httptest.NewServer, always(200))
	h := NewElasticHook(srv.URL + "/logs/_doc")
	h.Addresses = nil
	for i := 0; i < 5; i++ {
		h.Addresses = append(h.Addresses, "http://"+freeAddr(t))
	}
	h.Addresses = append(h.Addresses, srv.URL)
	h.OnError = failOnError(t)
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	h.Close()
	if got := len(srv.received()); got != 1 {
		t.Fatalf("one of the addresses works, but %d of 1 entries arrived", got)
	}
}

func TestElasticHook_WithoutIndex_RequestTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)
	h := NewElasticHook(srv.URL)
	h.RequestTimeout = 50 * time.Millisecond
	start := time.Now()
	if err := h.Fire(context.Background(), &Entry{Message: "x"}); err == nil {
		t.Error("an unanswered request was not reported")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("the log call took %v", took)
	}
}

// Every entry is stored or reported, whatever the server does. Entries may be stored twice.
func TestElasticHook_RandomFailures(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			stored := map[string]bool{}
			random := rand.New(rand.NewSource(1))
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				lines := strings.Split(strings.TrimSpace(readAll(r.Body)), "\n")
				mu.Lock()
				defer mu.Unlock()
				w.Header().Set("X-Elastic-Product", "Elasticsearch")
				switch random.Intn(6) {
				case 0:
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				case 1:
					panic(http.ErrAbortHandler) // drops the connection
				}
				var items []string
				for i := 1; i < len(lines); i += 2 {
					code := []int{201, 201, 201, 429, 400}[random.Intn(5)]
					if code == 201 {
						var doc struct{ Message string }
						_ = json.Unmarshal([]byte(lines[i]), &doc)
						stored[doc.Message] = true
					}
					items = append(items, fmt.Sprintf(`{"index":{"status":%d}}`, code))
				}
				fmt.Fprintf(w, `{"errors":true,"items":[%s]}`, strings.Join(items, ","))
			}))
			defer srv.Close()
			h := NewElasticHook(srv.URL + "/logs/_doc")
			h.UseBulk, h.FlushActions, h.BulkWorkers, h.MaxInFlightBulks = bulk, 10, 4, 4
			h.RetryMax, h.RetryWaitMin, h.RetryWaitMax = 3, time.Millisecond, time.Millisecond
			reported := 0
			h.OnError = func(err error) {
				mu.Lock()
				defer mu.Unlock()
				var lost int
				for _, format := range []string{"elasticsearch: bulk partial failure: %d/", "elasticsearch: bulk status 429 Too Many Requests: %d of"} {
					if n, _ := fmt.Sscanf(err.Error(), format, &lost); n == 1 {
						reported += lost
						return
					}
				}
				reported += 10 // the whole request, or at least one entry of it
			}
			const n = 1000
			for i := 0; i < n; i++ {
				if err := h.Fire(context.Background(), &Entry{Message: strconv.Itoa(i)}); err != nil {
					t.Fatal(err)
				}
			}
			h.Close()
			if len(stored)+reported < n || len(stored) < n/2 {
				t.Errorf("%d entries logged, but only %d stored and at most %d reported", n, len(stored), reported)
			}
		})
	}
}

func TestLegacyElasticHook_DoesNotWaitForTheRestOfTheReply(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		w.(http.Flusher).Flush()
		<-release
	}))
	defer srv.Close()
	defer close(release)
	start := time.Now()
	if err := (&LegacyElasticHook{Endpoint: srv.URL}).Fire(context.Background(), &Entry{Message: "x"}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("the server accepted the entry at once, but the log call took %v", took)
	}
}

func TestElasticHook_DataStream(t *testing.T) {
	for name, bulk := range map[string]bool{"bulk": true, "one by one": false} {
		t.Run(name, func(t *testing.T) {
			var stored atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Elastic-Product", "Elasticsearch")
				var items []string
				lines := strings.Split(strings.TrimSpace(readAll(r.Body)), "\n")
				for i := 0; i < len(lines); i += 2 { // data streams refuse everything but create
					if strings.HasPrefix(lines[i], `{"create":`) {
						stored.Add(1)
						items = append(items, `{"create":{"status":201}}`)
					} else {
						items = append(items, `{"index":{"status":400}}`)
					}
				}
				fmt.Fprintf(w, `{"errors":%v,"items":[%s]}`, stored.Load() == 0, strings.Join(items, ","))
			}))
			defer srv.Close()
			h := NewElasticHook(srv.URL + "/logs-app-default/_doc")
			h.UseBulk, h.OnError = bulk, failOnError(t)
			for i := 0; i < 5; i++ {
				_ = h.Fire(context.Background(), &Entry{Message: "x"})
			}
			h.Close()
			if stored.Load() != 5 {
				t.Fatalf("%d of 5 entries were stored", stored.Load())
			}
		})
	}
}

func TestElasticHook_ShortOutageDuringClose(t *testing.T) {
	start := time.Now()
	srv := newESServer(t, httptest.NewServer, func(int) int {
		if time.Since(start) < 50*time.Millisecond {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	h := NewElasticHook(srv.URL + "/logs/_doc")
	h.RetryMax, h.RetryWaitMin = 1, 200*time.Millisecond
	h.OnError = failOnError(t)
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	h.Close() // sends the entry for the first time
	if got := len(srv.received()); got != 1 {
		t.Fatalf("%d of 1 entries arrived", got)
	}
}
