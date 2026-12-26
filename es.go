package logkit

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
)

// ElasticHook sends logs to Elasticsearch using the official client.
// It operates asynchronously: Fire enqueues entries, and a background worker
// sends them with the bulk API, either in batches or one by one.
//
// Compatible with Elasticsearch 7.14+ and 8.x servers when using the v8 client.
//
// Features:
// - Async background I/O with bounded queue; non-blocking Fire (drops on full).
// - Bulk ingestion with configurable flush policies (actions/bytes/interval).
// - Optional auto-create index (with custom settings/mappings).
// - Auth: Basic, API key, Bearer; TLS config; custom headers.
// - Optional ingest pipeline per document.
//
// Notes:
// - Ensure to call Close() on shutdown to flush and stop the worker.
type ElasticHook struct {
	// Elasticsearch client (constructed from configuration if nil).
	es *elasticsearch.Client

	// Connection/config
	Addresses   []string // e.g., []{"http://localhost:9200"}
	CloudID     string
	Username    string
	Password    string
	APIKey      string // base64 "id:api_key" or API key value;
	BearerToken string
	TLSConfig   *tls.Config
	Header      map[string]string // default headers added to every request
	Transport   http.RoundTripper // optional custom transport (advanced)

	// Indexing options
	Index           string // required (extracted from Endpoint if provided to NewElasticHook)
	Pipeline        string // optional ingest pipeline name
	Formatter       Formatter
	AutoCreateIndex bool                        // ensure that the index exists before first write on it
	Schema          map[string]any              // optional: {"settings": {...}, "mappings": {...}}
	RetryMax        int                         // retry attempts for bulk/index calls (default 2)
	RetryWaitMin    time.Duration               // initial backoff (default 200ms)
	RetryWaitMax    time.Duration               // max backoff (default 2s)
	RequestTimeout  time.Duration               // limit for one request (default 30s)
	OnError         func(error)                 // optional error handler
	OnDrop          func(*Entry)                // called when the queue is full, and for what is left in it when Close gives up
	ExtraMetaFn     func(*Entry) map[string]any // optional: enrich index action meta per entry

	// Bulk configuration
	UseBulk          bool          // send entries in batches; otherwise each one gets its own request
	FlushActions     int           // flush when buffered items reach this count
	FlushBytes       int           // flush when buffered bytes reach this value
	FlushInterval    time.Duration // flush periodically
	BulkWorkers      int           // parallel requests (>=1). Default 1.
	BulkQueueSize    int           // channel capacity. Default 4096
	MaxInFlightBulks int           // limit concurrent bulk requests. Default = BulkWorkers

	CloseTimeout time.Duration // how long Close tries to send queued entries. Default 5s

	// Legacy convenience: If user called NewElasticHook("http://host:9200/index/_doc")
	// we'll parse into Addresses and Index. DocumentType is not used by ES v8.
	// Without an Index, each entry is posted to Endpoint while the caller waits. That is why
	// there are no retries then unless RetryMax is set, and why RequestTimeout is 5s by default.
	Endpoint string

	// internals
	startOnce sync.Once
	startErr  error // why the hook can't send, if it can't
	closing   closer
	ctx       context.Context // cancelled when Close gives up
	cancel    context.CancelFunc
	queue     *queue[bulkItem]
	unsent    chan []bulkItem // when the worker ends, it returns what it didn't send here
	wg        sync.WaitGroup
	handlers  handlers

	indexMu    sync.Mutex
	indexReady bool // AutoCreateIndex has nothing left to do

	legacyOnce sync.Once
	legacy     *LegacyElasticHook // sends entries if there is no Index, see Fire
}

var errElasticClosed = errors.New("elasticsearch: hook is closed")

// bulkItem is an entry on its way to Elasticsearch.
type bulkItem struct {
	entry  *Entry // for OnDrop, if that is set
	action []byte // the line that says where and how to store the document
	src    []byte // serialized document (formatter output) on one line
}

// NewElasticHook maintains the old signature but now initializes an ES-backed hook.
// If endpoint has the form http[s]://host:port/index/_doc, it extracts the address and index.
// Otherwise, treat the whole string as a base address; user must set Index later.
func NewElasticHook(endpoint string) *ElasticHook {
	h := &ElasticHook{
		Endpoint:      endpoint,
		Formatter:     JSONFormatter{},
		UseBulk:       true,
		FlushActions:  1000,
		FlushBytes:    1 << 20, // 1 MiB
		FlushInterval: 2 * time.Second,
		BulkWorkers:   1,
		BulkQueueSize: 4096,
	}
	h.parseEndpoint(endpoint)
	return h
}

// NewElasticHookWithClient allows injecting a pre-configured client and index.
func NewElasticHookWithClient(es *elasticsearch.Client, index string) *ElasticHook {
	return &ElasticHook{
		es:            es,
		Index:         index,
		Formatter:     JSONFormatter{},
		UseBulk:       true,
		FlushActions:  1000,
		FlushBytes:    1 << 20,
		FlushInterval: 2 * time.Second,
		BulkWorkers:   1,
		BulkQueueSize: 4096,
	}
}

func (h *ElasticHook) parseEndpoint(endpoint string) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme == "" || u.Host == "" {
		// not a full URL; leave Index empty and let the user set fields explicitly
		if endpoint != "" && strings.HasPrefix(endpoint, "http") {
			h.Addresses = []string{endpoint}
		}
		return
	}
	// Extract base (with the login, if there is one) and potential index
	base := url.URL{Scheme: u.Scheme, User: u.User, Host: u.Host}
	h.Addresses = []string{base.String()}
	// Expect path like /index/_doc or /index
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) > 0 && parts[0] != "" {
		h.Index = parts[0]
	}
}

// prepareClientAndStart constructs the ES client and starts workers on first use. If that
// isn't possible, it returns the reason every time, so that no entry is lost silently.
func (h *ElasticHook) prepareClientAndStart() error {
	h.startOnce.Do(func() {
		// Build client if not provided
		if h.es == nil {
			cfg := elasticsearch.Config{
				Addresses: h.Addresses,
				CloudID:   h.CloudID,
				Username:  h.Username,
				Password:  h.Password,
				APIKey:    h.APIKey,

				DisableRetry: true, // the hook does this itself, see retry
			}

			// Bearer token support. h.Header is set on each request instead, because that
			// also works with a client that was passed in.
			if tok := strings.TrimSpace(h.BearerToken); tok != "" {
				cfg.Header = http.Header{"Authorization": {"Bearer " + tok}}
			}

			// Custom Transport/TLS
			if h.Transport != nil {
				cfg.Transport = h.Transport
			} else if h.TLSConfig != nil {
				cfg.Transport = tlsTransport(h.TLSConfig)
			} else if _, ok := http.DefaultTransport.(*http.Transport); !ok {
				cfg.Transport = http.DefaultTransport // wrapped by the program; the client only accepts it like this
			}
			es, err := elasticsearch.NewClient(cfg)
			if err != nil {
				h.startErr = err
				return
			}
			h.es = es
		}

		// Context and channels
		h.ctx, h.cancel = context.WithCancel(context.Background())

		qSize := h.BulkQueueSize
		if qSize <= 0 {
			qSize = 4096
		}
		h.queue = newQueue[bulkItem](qSize)
		h.unsent = make(chan []bulkItem, 1)

		if h.BulkWorkers <= 0 {
			h.BulkWorkers = 1
		}
		if h.MaxInFlightBulks <= 0 {
			h.MaxInFlightBulks = h.BulkWorkers
		}

		h.startWorker()
	})
	return h.startErr
}

// tlsTransport returns Go's default HTTP transport with the given TLS settings.
func tlsTransport(cfg *tls.Config) *http.Transport {
	tr, ok := http.DefaultTransport.(*http.Transport)
	if ok {
		tr = tr.Clone()
	} else { // the program replaced the default transport
		tr = &http.Transport{Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true}
	}
	tr.TLSClientConfig = cfg.Clone() // the transport changes its config
	return tr
}

// legacyHook returns a hook that posts to Endpoint with the same login and TLS settings.
func (h *ElasticHook) legacyHook() *LegacyElasticHook {
	h.legacyOnce.Do(func() {
		h.legacy = &LegacyElasticHook{
			Endpoint:    h.Endpoint,
			Formatter:   h.Formatter,
			Header:      h.requestHeader(),
			Username:    h.Username,
			Password:    h.Password,
			APIKey:      h.APIKey,
			BearerToken: h.BearerToken,
			TLSConfig:   h.TLSConfig,

			RetryMax:     h.RetryMax,
			RetryWaitMin: h.RetryWaitMin,
			RetryWaitMax: h.RetryWaitMax,
		}
		timeout := h.RequestTimeout
		if timeout <= 0 {
			timeout = legacyTimeout
		}
		h.legacy.Client = &http.Client{Timeout: timeout, Transport: h.Transport}
		if h.Transport != nil {
			h.legacy.TLSConfig = nil // the transport has its own
		}
	})
	return h.legacy
}

// requestHeader returns the custom headers for one request.
func (h *ElasticHook) requestHeader() http.Header {
	header := http.Header{}
	for k, v := range h.Header {
		header.Add(strings.TrimSpace(k), v)
	}
	return header
}

// Fire enqueues the formatted entry for async send. Never blocks; drops on full.
// It returns an error if the hook is misconfigured or closed. Problems with delivering
// entries go to OnError.
func (h *ElasticHook) Fire(ctx context.Context, e *Entry) error {
	// Fallback: if no Index was parsed/provided but we have a concrete Endpoint,
	// perform a direct HTTP POST compatible with the legacy behavior. This keeps
	// examples/tests that pass a bare URL (without /index) working.
	if h.Index == "" && strings.TrimSpace(h.Endpoint) != "" {
		if h.closing.called() {
			return errElasticClosed
		}
		return h.legacyHook().Fire(ctx, e)
	}
	if h.Index == "" {
		return errors.New("elasticsearch: Index is required")
	}
	if err := h.prepareClientAndStart(); err != nil {
		return err
	}

	body, err := orJSON(h.Formatter).Format(e)
	if err != nil {
		return err
	}

	// Build action meta for bulk or per-doc indexing
	meta := map[string]any{
		"_index": h.Index,
	}
	if h.Pipeline != "" {
		meta["pipeline"] = h.Pipeline
	}
	if h.ExtraMetaFn != nil {
		if extra := h.ExtraMetaFn(e); len(extra) > 0 {
			for k, v := range extra {
				meta[k] = v
			}
		}
	}

	// Entries share a request, so make sure that this one can't break it for the others.
	operation := "create" // the only one that data streams accept
	if meta["_id"] != nil {
		operation = "index" // replaces the document instead of failing if it is sent twice
	}
	action, err := json.Marshal(map[string]any{operation: meta})
	if err != nil {
		return fmt.Errorf("elasticsearch: invalid metadata: %w", err)
	}
	var doc bytes.Buffer // also a copy, because the formatter may use its buffer again
	if err := json.Compact(&doc, body); err != nil {
		return fmt.Errorf("elasticsearch: the formatted entry is not JSON: %w", err)
	}

	item := bulkItem{action: action, src: doc.Bytes()}
	if h.OnDrop != nil {
		item.entry = e.detached()
	}
	err = h.queue.add(item)
	if errors.Is(err, errQueueClosed) {
		return errElasticClosed
	}
	if err != nil {
		h.handlers.queueFull(e, errors.New("elasticsearch: entry dropped (queue full)"), h.OnDrop, h.OnError)
	}
	return nil
}

// Close sends the entries that are still queued, then stops the background workers. If that
// takes longer than CloseTimeout, it gives up, reports that to OnError, and passes what is
// left in the queue to OnDrop.
func (h *ElasticHook) Close() error {
	limit := h.CloseTimeout
	if limit <= 0 {
		limit = defaultCloseTimeout
	}
	h.closing.run(limit, func() {
		defer h.handlers.muted.Store(true)
		// If nothing was logged yet, this stops the hook from starting later.
		h.startOnce.Do(func() { h.startErr = errElasticClosed })
		if h.queue == nil {
			return
		}
		h.queue.close()
		if !waitAtMost(&h.wg, limit) {
			h.emitErr(fmt.Errorf("elasticsearch: gave up closing after %v, some entries were not sent", limit))
			h.cancel() // ends the worker and the requests that are still running
			h.drop(<-h.unsent...)
			for it := range h.queue.items {
				h.drop(it)
			}
			waitAtMost(&h.wg, time.Second)
		}
		h.cancel()
	})
	return nil
}

// startWorker starts the goroutine that takes entries from the queue and sends them.
func (h *ElasticHook) startWorker() {
	flushActions := maxInt(h.FlushActions, 1000)
	if !h.UseBulk {
		flushActions = 1
	}
	flushBytes := maxInt(h.FlushBytes, 1<<20)
	flushInterval := h.FlushInterval
	if flushInterval <= 0 {
		flushInterval = 2 * time.Second
	}

	sem := make(chan struct{}, maxInt(h.MaxInFlightBulks, 1))

	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		var batch []bulkItem
		defer func() { h.unsent <- batch }()
		size := 0
		ticker := time.NewTicker(flushInterval)
		defer ticker.Stop()

		// flush sends the batch, or keeps it if Close has given up.
		flush := func() {
			if len(batch) == 0 {
				return
			}
			select {
			case sem <- struct{}{}:
			case <-h.ctx.Done():
			}
			if h.ctx.Err() != nil {
				return
			}
			items := batch
			batch, size = nil, 0
			h.wg.Add(1)
			go func() {
				defer h.wg.Done()
				defer func() { <-sem }()
				h.bulkSend(h.ctx, items)
			}()
		}

		for h.ctx.Err() == nil {
			select {
			case <-h.ctx.Done():
			case it, ok := <-h.queue.items:
				if !ok { // closed, and nothing left to read
					flush()
					return
				}
				batch = append(batch, it)
				size += len(it.action) + len(it.src) + 2 // and their line breaks
				if len(batch) >= flushActions || size >= flushBytes {
					flush()
				}
			case <-ticker.C:
				flush()
			}
		}
	}()
}

// retry calls send until it succeeds, fails for good, or runs out of attempts. An attempt only
// counts as failed when none of the addresses could be reached.
func (h *ElasticHook) retry(ctx context.Context, send func(context.Context) error) error {
	closing := h.queue.done
	for attempt := 0; ; attempt++ {
		err := h.attempt(ctx, send)
		for other := 1; other < len(h.Addresses) && isConnectionError(err); other++ {
			err = h.attempt(ctx, send) // the client moves on to the next address
		}
		if err == nil || attempt >= maxInt(h.RetryMax, 2) || !isTransient(err) {
			return err
		}
		select {
		case <-time.After(backoff(attempt, h.RetryWaitMin, h.RetryWaitMax)):
		case <-closing:
			// Close is waiting, so try again right away, but only once and without counting it.
			closing = nil
			attempt--
		case <-ctx.Done():
			return err
		}
	}
}

// attempt calls send once, with a time limit. Before that, it makes sure that the index exists.
func (h *ElasticHook) attempt(ctx context.Context, send func(context.Context) error) error {
	limit := h.RequestTimeout
	if limit <= 0 {
		limit = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	if err := h.prepareIndex(ctx); err != nil {
		return err
	}
	return send(ctx)
}

// prepareIndex creates the index if AutoCreateIndex asks for it. It returns an error only if
// it makes sense to try again. Otherwise the entries are sent anyway, because they may still
// be accepted, for example if the index exists but the user isn't allowed to look it up.
func (h *ElasticHook) prepareIndex(ctx context.Context) error {
	if !h.AutoCreateIndex {
		return nil
	}
	h.indexMu.Lock()
	defer h.indexMu.Unlock()
	if h.indexReady {
		return nil
	}
	err := h.ensureIndex(ctx)
	if isTransient(err) {
		return err
	}
	h.indexReady = true
	h.emitErr(err)
	return nil
}

// statusError is a reply from Elasticsearch that isn't a success.
type statusError struct {
	op, body string
	code     int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("elasticsearch: %s status %d %s: %s", e.op, e.code, http.StatusText(e.code), e.body)
}

func checkStatus(op string, code int, body io.Reader) error {
	if code >= 200 && code < 300 {
		return nil
	}
	text, _ := io.ReadAll(body)
	return &statusError{op: op, code: code, body: string(text)}
}

// closeBody closes a reply. It reads a short rest first, because the connection can't be used
// again otherwise. Without a length, the server may keep the reply open, so don't wait for it.
func closeBody(header http.Header, body io.ReadCloser) {
	if n, err := strconv.Atoi(header.Get("Content-Length")); err == nil && n <= 64<<10 {
		_, _ = io.Copy(io.Discard, body)
	}
	_ = body.Close()
}

// permanentError is an error that trying again can't fix.
type permanentError struct{ error }

// isTransient reports whether it makes sense to try again. For errors it doesn't know, it does:
// storing an entry twice is better than losing it.
func isTransient(err error) bool {
	var status *statusError
	if errors.As(err, &status) {
		// Elasticsearch also refuses valid logins with 401 for a while when it starts.
		return shouldRetryStatus(status.code) || status.code == http.StatusUnauthorized
	}
	var permanent permanentError
	var certificate *tls.CertificateVerificationError
	return err != nil && !errors.As(err, &permanent) && !errors.As(err, &certificate) &&
		!errors.Is(err, context.Canceled) &&
		!strings.Contains(err.Error(), "the server is not Elasticsearch") // from the client, after sending
}

// isConnectionError reports whether there was no reply, so that another server may do better.
func isConnectionError(err error) bool {
	var status *statusError
	return isTransient(err) && !errors.As(err, &status)
}

// bulkSend sends a batch. Entries that Elasticsearch is too busy for are sent again. What
// can't be delivered is reported to OnError.
func (h *ElasticHook) bulkSend(ctx context.Context, items []bulkItem) {
	total, rejected := len(items), 0
	err := h.retry(ctx, func(ctx context.Context) error {
		resp, err := h.es.Bulk(bulkBody(items), h.es.Bulk.WithContext(ctx), func(r *esapi.BulkRequest) {
			r.Header = h.requestHeader()
		})
		if err != nil {
			return err
		}
		defer closeBody(resp.Header, resp.Body)
		if err := checkStatus("bulk", resp.StatusCode, resp.Body); err != nil {
			return err
		}
		var reply struct {
			Errors bool `json:"errors"`
			Items  []map[string]struct {
				Status int `json:"status"`
			} `json:"items"` // in the same order as the request
		}
		if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
			// The entries are probably stored already.
			return permanentError{fmt.Errorf("elasticsearch: can't read the bulk reply: %w", err)}
		}
		if !reply.Errors {
			return nil
		}
		var again []bulkItem
		busy := 0
		for i, item := range reply.Items {
			code := 0
			for _, result := range item { // there is one, under the name of the operation
				code = result.Status
			}
			switch {
			case i >= len(items) || code < 300:
			case shouldRetryStatus(code):
				again, busy = append(again, items[i]), code
			default:
				rejected++
			}
		}
		if len(again) == 0 {
			return nil
		}
		items = again
		return &statusError{op: "bulk", code: busy, body: fmt.Sprintf("%d of %d entries not accepted", len(again), total)}
	})
	h.emitErr(err)
	if rejected > 0 {
		h.emitErr(fmt.Errorf("elasticsearch: bulk partial failure: %d/%d failed", rejected, total))
	}
}

// bulkBody returns the items in the format of the bulk API: for each one the action on a line,
// then the document on the next.
func bulkBody(items []bulkItem) io.Reader {
	var b bytes.Buffer
	for _, it := range items {
		b.Write(it.action)
		b.WriteByte('\n')
		b.Write(it.src)
		b.WriteByte('\n')
	}
	return bytes.NewReader(b.Bytes())
}

// ensureIndex creates the index if it does not exist, optionally using h.Schema.
// h.Schema can include "settings" and/or "mappings".
func (h *ElasticHook) ensureIndex(ctx context.Context) error {
	// Exists
	ex, err := h.es.Indices.Exists([]string{h.Index}, h.es.Indices.Exists.WithContext(ctx), func(r *esapi.IndicesExistsRequest) {
		r.Header = h.requestHeader()
	})
	if err != nil {
		return err
	}
	defer closeBody(ex.Header, ex.Body)
	if ex.StatusCode != http.StatusNotFound {
		return checkStatus("index exists", ex.StatusCode, ex.Body)
	}

	var body io.Reader
	if len(h.Schema) > 0 {
		buf, err := json.Marshal(h.Schema)
		if err != nil {
			return permanentError{fmt.Errorf("elasticsearch: invalid schema: %w", err)}
		}
		body = bytes.NewReader(buf)
	}

	res, err := h.es.Indices.Create(h.Index, h.es.Indices.Create.WithContext(ctx), func(r *esapi.IndicesCreateRequest) {
		r.Body = body
		r.Header = h.requestHeader()
	})
	if err != nil {
		return err
	}
	defer closeBody(res.Header, res.Body)
	err = checkStatus("create index", res.StatusCode, res.Body)
	if err != nil && strings.Contains(err.Error(), "resource_already_exists_exception") {
		return nil // another process created it in the meantime
	}
	return err
}

// drop passes entries that were never sent to the OnDrop handler if configured. Only Close uses
// it, so the handler gets one entry after the other.
func (h *ElasticHook) drop(items ...bulkItem) {
	for _, it := range items {
		if it.entry != nil {
			h.OnDrop(it.entry)
		}
	}
}

// emitErr passes errors to the OnError handler if configured
func (h *ElasticHook) emitErr(err error) {
	if err != nil && h.OnError != nil && !h.handlers.muted.Load() {
		h.OnError(err)
	}
}

// backoff returns how long to wait after a failed attempt (from 0): min, then twice as long
// each time, up to max. The defaults are 200ms and 2s.
func backoff(attempt int, min, max time.Duration) time.Duration {
	if min <= 0 {
		min = 200 * time.Millisecond
	}
	if max <= 0 {
		max = 2 * time.Second
		if min > max {
			max = min
		}
	}
	d := min
	for ; attempt > 0 && d < max; attempt-- {
		d *= 2
	}
	if d > max {
		d = max
	}
	return d
}

func shouldRetryStatus(code int) bool {
	switch code {
	case 429, 502, 503, 504:
		return true
	default:
		return false
	}
}

// Helper for integer defaults
func maxInt(v, def int) int {
	if v <= 0 {
		return def
	}
	return v
}

// -----------------------------------------------------------------------------
// Optional legacy HTTP-only hook (no official ES client).
// -----------------------------------------------------------------------------

// LegacyElasticHook posts JSON logs to a generic HTTP ingestion endpoint or Elasticsearch
// without pulling in the official client. It supports TLS, Basic/ApiKey/Bearer auth,
// simple retries, and ES 7/8-style index paths. This exists for users who prefer
// a minimal dependency footprint or who need to hit non-ES-compatible endpoints.
type LegacyElasticHook struct {
	// Direct endpoint to POST to (e.g., https://host:9200/logs/_doc).
	// If empty, the endpoint is built from BaseURL, Index, and DocumentType.
	Endpoint string

	// Optional components to build the endpoint:
	// BaseURL: e.g., https://host:9200
	// Index: target index name (required if Endpoint is empty)
	// DocumentType: usually "_doc" for ES 7/8. If empty, defaults to "_doc".
	BaseURL      string
	Index        string
	DocumentType string

	// HTTP client. If nil, a default client with timeout is created.
	Client *http.Client

	// Optional per-request headers.
	Header http.Header

	// Log entry formatter. Defaults to JSONFormatter.
	Formatter Formatter

	// Authentication options (priority: Bearer > APIKey > Basic).
	Username    string
	Password    string
	APIKey      string // "Authorization: ApiKey <APIKey>"
	BearerToken string // "Authorization: Bearer <Token>"

	// TLS settings for HTTPS.
	TLSConfig          *tls.Config
	InsecureSkipVerify bool

	// Retry policy for transient errors (e.g., 429, 502, 503, 504 or temporary net errors).
	RetryMax     int
	RetryWaitMin time.Duration
	RetryWaitMax time.Duration

	clientOnce sync.Once
	client     *http.Client // Client with the settings above, see httpClient
	clientErr  error
}

// legacyTimeout limits each request, unless the caller brings their own client.
const legacyTimeout = 5 * time.Second

// buildEndpoint returns the URL to POST the log to.
func (h *LegacyElasticHook) buildEndpoint() (string, error) {
	if h.Endpoint != "" {
		return h.Endpoint, nil
	}
	if h.BaseURL == "" || h.Index == "" {
		return "", errors.New("missing endpoint or BaseURL/Index")
	}
	docType := h.DocumentType
	if strings.TrimSpace(docType) == "" {
		docType = "_doc"
	}
	base := strings.TrimRight(h.BaseURL, "/")
	return fmt.Sprintf("%s/%s/%s", base, url.PathEscape(h.Index), url.PathEscape(docType)), nil
}

// httpClient returns the client to send with. It applies the TLS settings to a copy of
// Client, because the caller may use Client for other things too.
func (h *LegacyElasticHook) httpClient() (*http.Client, error) {
	h.clientOnce.Do(func() {
		c := http.Client{Timeout: legacyTimeout}
		if h.Client != nil {
			c = *h.Client
		}
		if h.TLSConfig != nil || h.InsecureSkipVerify {
			tlsConfig := &tls.Config{}
			if h.TLSConfig != nil {
				tlsConfig = h.TLSConfig.Clone()
			}
			if h.InsecureSkipVerify {
				tlsConfig.InsecureSkipVerify = true //nolint:gosec
			}
			tr, standard := c.Transport.(*http.Transport)
			switch {
			case c.Transport == nil || standard && tr == nil:
				c.Transport = tlsTransport(tlsConfig)
			case standard:
				tr = tr.Clone()
				tr.TLSClientConfig = tlsConfig
				c.Transport = tr
			default:
				h.clientErr = errors.New("elasticsearch: can't add TLS settings to the custom Transport in Client, set them there")
			}
		}
		c.CheckRedirect = keepPost(c.CheckRedirect)
		h.client = &c
	})
	return h.client, h.clientErr
}

// keepPost stops at a redirect that turns the POST into a GET. Following it would lose the
// entry, although the reply may look like a success.
func keepPost(next func(*http.Request, []*http.Request) error) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		if req.Method != http.MethodPost {
			return http.ErrUseLastResponse
		}
		if next != nil {
			return next(req, via)
		}
		if len(via) >= 10 { // like Go's own check
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
}

// setAuth applies the appropriate Authorization headers or basic auth to the request.
func (h *LegacyElasticHook) setAuth(req *http.Request) {
	// Priority: Bearer > APIKey > Basic
	if token := strings.TrimSpace(h.BearerToken); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
		return
	}
	if key := strings.TrimSpace(h.APIKey); key != "" {
		req.Header.Set("Authorization", "ApiKey "+key)
		return
	}
	if h.Username != "" || h.Password != "" {
		req.SetBasicAuth(h.Username, h.Password)
	}
}

// doWithRetry executes the request with a simple exponential backoff retry policy.
func (h *LegacyElasticHook) doWithRetry(req *http.Request) (*http.Response, error) {
	client, err := h.httpClient()
	if err != nil {
		return nil, err
	}
	for attempt := 0; ; attempt++ {
		resp, err := client.Do(req)
		transient := isTransient(err) || err == nil && shouldRetryStatus(resp.StatusCode)
		if !transient || attempt >= h.RetryMax {
			return resp, err
		}
		if err == nil {
			closeBody(resp.Header, resp.Body)
		}
		if !pause(req.Context(), backoff(attempt, h.RetryWaitMin, h.RetryWaitMax)) {
			return nil, req.Context().Err()
		}
		// The failed attempt used up the body, so start it over.
		if req.Body, err = req.GetBody(); err != nil {
			return nil, err
		}
	}
}

// Fire sends the formatted log entry to the configured endpoint using HTTP POST.
func (h *LegacyElasticHook) Fire(ctx context.Context, e *Entry) error {
	endpoint, err := h.buildEndpoint()
	if err != nil {
		return err
	}
	formatter := orJSON(h.Formatter)
	body, err := formatter.Format(e)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}

	for k, vs := range h.Header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}

	ct := formatter.ContentType()
	if ct == "" {
		ct = "application/json"
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", ct)
	}

	h.setAuth(req)

	resp, err := h.doWithRetry(req)
	if err != nil {
		return err
	}
	defer closeBody(resp.Header, resp.Body)

	if resp.StatusCode >= 300 {
		return errors.New("elasticsearch returned status " + resp.Status)
	}
	return nil
}
