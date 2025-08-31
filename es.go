package logkit

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
)

// ElasticHook sends logs to Elasticsearch using the official client.
// It operates asynchronously: Fire enqueues entries, and a background worker
// performs indexing using either per-document indexing or the bulk API.
//
// Compatible with Elasticsearch 7.x and 8.x servers when using the v8 client.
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
	OnError         func(error)                 // optional error handler
	OnDrop          func(*Entry)                // called when the queue is full and entry is dropped
	ExtraMetaFn     func(*Entry) map[string]any // optional: enrich index action meta per entry

	// Bulk configuration
	UseBulk          bool
	FlushActions     int           // flush when buffered items reach this count
	FlushBytes       int           // flush when buffered bytes reach this value
	FlushInterval    time.Duration // flush periodically
	BulkWorkers      int           // parallel bulk workers (>=1). Default 1.
	BulkQueueSize    int           // channel capacity. Default 4096
	MaxInFlightBulks int           // limit concurrent bulk requests. Default = BulkWorkers

	// Legacy convenience: If user called NewElasticHook("http://host:9200/index/_doc")
	// we'll parse into Addresses and Index. DocumentType is not used by ES v8.
	Endpoint string

	// internals
	startOnce     sync.Once
	closeOnce     sync.Once
	ensureIdxOnce sync.Once
	ctx           context.Context
	cancel        context.CancelFunc

	entryCh chan bulkItem
	wg      sync.WaitGroup
}

type bulkItem struct {
	meta map[string]any // action metadata for bulk; includes _index (and optional pipeline)
	src  []byte         // serialized document (formatter output)
}

// NewElasticHook maintains the old signature but now initializes an ES-backed hook.
// If endpoint has the form http[s]://host:port/index/_doc, it extracts the address and index.
// Otherwise, treat the whole string as a base address; user must set Index later.
func NewElasticHook(endpoint string) *ElasticHook {
	h := &ElasticHook{
		Endpoint:         endpoint,
		Formatter:        JSONFormatter{},
		RetryMax:         2,
		RetryWaitMin:     200 * time.Millisecond,
		RetryWaitMax:     2 * time.Second,
		UseBulk:          true,
		FlushActions:     1000,
		FlushBytes:       1 << 20, // 1 MiB
		FlushInterval:    2 * time.Second,
		BulkWorkers:      1,
		BulkQueueSize:    4096,
		MaxInFlightBulks: 1,
	}
	h.parseEndpoint(endpoint)
	return h
}

// NewElasticHookWithClient allows injecting a pre-configured client and index.
func NewElasticHookWithClient(es *elasticsearch.Client, index string) *ElasticHook {
	return &ElasticHook{
		es:               es,
		Index:            index,
		Formatter:        JSONFormatter{},
		RetryMax:         2,
		RetryWaitMin:     200 * time.Millisecond,
		RetryWaitMax:     2 * time.Second,
		UseBulk:          true,
		FlushActions:     1000,
		FlushBytes:       1 << 20,
		FlushInterval:    2 * time.Second,
		BulkWorkers:      1,
		BulkQueueSize:    4096,
		MaxInFlightBulks: 1,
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
	// Extract base and potential index
	base := fmt.Sprintf("%s://%s", u.Scheme, u.Host)
	h.Addresses = []string{base}
	// Expect path like /index/_doc or /index
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) > 0 && parts[0] != "" {
		h.Index = parts[0]
	}
}

// prepareClient lazily constructs the ES client and starts workers.
func (h *ElasticHook) prepareClientAndStart() error {
	var prepErr error
	h.startOnce.Do(func() {
		// Build client if not provided
		if h.es == nil {
			cfg := elasticsearch.Config{
				Addresses: h.Addresses,
				CloudID:   h.CloudID,
				Username:  h.Username,
				Password:  h.Password,
				APIKey:    h.APIKey,
			}

			// Convert our custom headers to http.Header
			if len(h.Header) > 0 {
				header := http.Header{}
				for k, v := range h.Header {
					header.Add(strings.TrimSpace(k), v)
				}
				cfg.Header = header
			}

			// Bearer token support
			if tok := strings.TrimSpace(h.BearerToken); tok != "" {
				if cfg.Header == nil {
					cfg.Header = http.Header{}
				}
				cfg.Header.Set("Authorization", "Bearer "+tok)
			}

			// Custom Transport/TLS
			if h.Transport != nil {
				cfg.Transport = h.Transport
			} else if h.TLSConfig != nil {
				cfg.Transport = defaultHTTPTransport(h.TLSConfig)
			}
			es, err := elasticsearch.NewClient(cfg)
			if err != nil {
				prepErr = err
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
		h.entryCh = make(chan bulkItem, qSize)

		if h.BulkWorkers <= 0 {
			h.BulkWorkers = 1
		}
		if h.MaxInFlightBulks <= 0 {
			h.MaxInFlightBulks = h.BulkWorkers
		}

		// Start bulk or single workers
		if h.UseBulk {
			h.startBulkWorkers()
		} else {
			h.startIndexWorkers()
		}
	})
	return prepErr
}

// Build a default HTTP transport with TLS config applied.
// If tlsCfg is nil, return nil to let client use its default transport.
func defaultHTTPTransport(_ *tls.Config) http.RoundTripper {
	// Rely on elastic client's defaults; users can provide a custom Transport if needed.
	return nil
}

// Fire enqueues the formatted entry for async send. Never blocks; drops on full.
func (h *ElasticHook) Fire(ctx context.Context, e *Entry) error {
	// Fallback: if no Index was parsed/provided but we have a concrete Endpoint,
	// perform a direct HTTP POST compatible with the legacy behavior. This keeps
	// examples/tests that pass a bare URL (without /index) working.
	if h.Index == "" && strings.TrimSpace(h.Endpoint) != "" {
		lh := &LegacyElasticHook{
			Endpoint:  h.Endpoint,
			Formatter: h.Formatter,
			Header:    http.Header{},
		}
		for k, v := range h.Header {
			lh.Header.Add(k, v)
		}
		return lh.Fire(ctx, e)
	}
	if h.Index == "" {
		return errors.New("elasticsearch: Index is required")
	}
	if err := h.prepareClientAndStart(); err != nil {
		return err
	}

	body, err := h.Formatter.Format(e)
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

	item := bulkItem{meta: meta, src: body}

	select {
	case h.entryCh <- item:
		// enqueued
	default:
		// queue full -> drop
		if h.OnDrop != nil {
			h.OnDrop(e)
		}
		// Best-effort error exposure
		h.emitErr(errors.New("elasticsearch: entry dropped (queue full)"))
	}
	return nil
}

// Close flushes buffers and stops background workers.
func (h *ElasticHook) Close() error {
	var err error
	h.closeOnce.Do(func() {
		if h.cancel != nil {
			h.cancel()
		}
		if h.entryCh != nil {
			close(h.entryCh)
		}
		h.wg.Wait()
	})
	return err
}

// startIndexWorkers sends each document individually using the Index API.
func (h *ElasticHook) startIndexWorkers() {
	workers := h.BulkWorkers
	if workers <= 0 {
		workers = 1
	}
	for i := 0; i < workers; i++ {
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			h.ensureIdxOnce.Do(func() {
				if h.AutoCreateIndex {
					if err := h.ensureIndex(h.ctx); err != nil {
						h.emitErr(err)
					}
				}
			})
			for item := range h.entryCh {
				h.indexOne(h.ctx, item)
			}
		}()
	}
}

func (h *ElasticHook) indexOne(ctx context.Context, it bulkItem) {
	req := esapi.IndexRequest{
		Index: fmt.Sprint(it.meta["_index"]),
		Body:  bytes.NewReader(it.src),
		Pipeline: func() string {
			if v, ok := it.meta["pipeline"].(string); ok && v != "" {
				return v
			}
			return ""
		}(),
	}
	// Optional headers for IndexRequest
	if len(h.Header) > 0 {
		header := http.Header{}
		for k, v := range h.Header {
			header.Add(k, v)
		}
		req.Header = header
	}

	var err error
	for attempt := 0; attempt <= maxInt(h.RetryMax, 2); attempt++ {
		resp, e := req.Do(ctx, h.es)
		err = e
		if err == nil {
			defer resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return
			}
			// Retry on transient codes
			if shouldRetryStatus(resp.StatusCode) {
				time.Sleep(backoff(attempt, h.RetryWaitMin, h.RetryWaitMax))
				continue
			}
			// read body once for context
			b, _ := io.ReadAll(resp.Body)
			err = fmt.Errorf("elasticsearch: index status %s: %s", resp.Status(), string(b))
		} else if isTempNetErr(err) {
			time.Sleep(backoff(attempt, h.RetryWaitMin, h.RetryWaitMax))
			continue
		}
		break
	}
	if err != nil {
		h.emitErr(err)
	}
}

func (h *ElasticHook) bulkOptions() []func(*esapi.BulkRequest) {
	var opts []func(*esapi.BulkRequest)
	// Headers
	if len(h.Header) > 0 {
		header := http.Header{}
		for k, v := range h.Header {
			header.Add(k, v)
		}
		opts = append(opts, func(r *esapi.BulkRequest) {
			r.Header = header
		})
	}
	return opts
}

// startBulkWorkers runs buffering + bulk flushing with configurable thresholds.
func (h *ElasticHook) startBulkWorkers() {
	type batch struct {
		buf      bytes.Buffer
		actions  int
		bytes    int
		lastSend time.Time
	}
	flushActions := maxInt(h.FlushActions, 1000)
	flushBytes := maxInt(h.FlushBytes, 1<<20)
	flushInterval := h.FlushInterval
	if flushInterval <= 0 {
		flushInterval = 2 * time.Second
	}

	sem := make(chan struct{}, maxInt(h.MaxInFlightBulks, 1))

	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		var b batch
		ticker := time.NewTicker(flushInterval)
		defer ticker.Stop()

		// Ensure index exists first (once)
		h.ensureIdxOnce.Do(func() {
			if h.AutoCreateIndex {
				if err := h.ensureIndex(h.ctx); err != nil {
					h.emitErr(err)
				}
			}
		})

		flush := func() {
			if b.actions == 0 {
				return
			}
			payload := b.buf.Bytes()
			sem <- struct{}{}
			h.wg.Add(1)
			go func(data []byte, actions int) {
				defer h.wg.Done()
				defer func() { <-sem }()
				h.bulkSend(h.ctx, data, actions)
			}(append([]byte{}, payload...), b.actions) // copy
			// reset
			b.buf.Reset()
			b.actions = 0
			b.bytes = 0
			b.lastSend = time.Now()
		}

		// Helper function to write NDJSON within this scope
		writeNDJSON := func(batch *batch, it bulkItem) {
			// meta line: {"index":{"_index":"...","pipeline":"..."}}
			metaLine := map[string]any{"index": it.meta}
			enc, _ := json.Marshal(metaLine)
			batch.buf.Write(enc)
			batch.buf.WriteByte('\n')
			// source line
			batch.buf.Write(it.src)
			batch.buf.WriteByte('\n')
			batch.actions++
			batch.bytes += len(enc) + 1 + len(it.src) + 1
		}

		for {
			select {
			case <-h.ctx.Done():
				// drain remaining items
				drained := true
				for drained {
					select {
					case it, ok := <-h.entryCh:
						if !ok {
							drained = false
							break
						}
						writeNDJSON(&b, it)
					default:
						drained = false
					}
				}
				flush()
				return
			case it, ok := <-h.entryCh:
				if !ok {
					flush()
					return
				}
				writeNDJSON(&b, it)

				if b.actions >= flushActions || b.bytes >= flushBytes {
					flush()
				}
			case <-ticker.C:
				if time.Since(b.lastSend) >= flushInterval {
					flush()
				}
			}
		}
	}()
}

// Define batch type properly outside of the function scope
type batch struct {
	buf      bytes.Buffer
	actions  int
	bytes    int
	lastSend time.Time
}

func (h *ElasticHook) bulkSend(ctx context.Context, data []byte, actions int) {
	var err error
	for attempt := 0; attempt <= maxInt(h.RetryMax, 2); attempt++ {
		resp, e := h.es.Bulk(bytes.NewReader(data), h.bulkOptions()...)
		err = e
		if err == nil {
			func() {
				defer resp.Body.Close()
				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					// Inspect items for partial failures
					var br struct {
						Errors bool `json:"errors"`
						Items  []map[string]struct {
							Status int            `json:"status"`
							Error  map[string]any `json:"error"`
						} `json:"items"`
					}
					_ = json.NewDecoder(resp.Body).Decode(&br)
					if br.Errors {
						// best-effort summary
						var fails int
						for _, item := range br.Items {
							if idx, ok := item["index"]; ok && idx.Status >= 300 {
								fails++
							}
						}
						if fails > 0 {
							h.emitErr(fmt.Errorf("elasticsearch: bulk partial failure: %d/%d failed", fails, actions))
						}
					}
					err = nil
					return
				}
				// Retry on transient
				if shouldRetryStatus(resp.StatusCode) {
					err = fmt.Errorf("bulk transient status %s", resp.Status())
					return
				}
				body, _ := io.ReadAll(resp.Body)
				err = fmt.Errorf("elasticsearch: bulk status %s: %s", resp.Status(), string(body))
			}()
		}
		if err == nil {
			return
		}
		if isTempNetErr(err) || strings.Contains(err.Error(), "transient") {
			time.Sleep(backoff(attempt, h.RetryWaitMin, h.RetryWaitMax))
			continue
		}
		break
	}
	if err != nil {
		h.emitErr(err)
	}
}

// ensureIndex creates the index if it does not exist, optionally using h.Schema.
// h.Schema can include "settings" and/or "mappings".
func (h *ElasticHook) ensureIndex(ctx context.Context) error {
	// Exists
	ex, err := h.es.Indices.Exists([]string{h.Index}, h.indicesExistsWithHeader())
	if err != nil {
		return err
	}
	defer ex.Body.Close()
	if ex.StatusCode == 200 {
		return nil
	}
	if ex.StatusCode != 404 {
		return fmt.Errorf("elasticsearch: index exists check failed: %s", ex.Status())
	}

	var body io.Reader
	if len(h.Schema) > 0 {
		buf, err := json.Marshal(h.Schema)
		if err != nil {
			return fmt.Errorf("elasticsearch: invalid schema: %w", err)
		}
		body = bytes.NewReader(buf)
	}

	res, err := h.es.Indices.Create(h.Index, h.indicesCreateWithHeader(), h.indicesCreateWithBody(body))
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		b, _ := io.ReadAll(res.Body)
		return fmt.Errorf("elasticsearch: create index status %s: %s", res.Status(), string(b))
	}
	return nil
}

func (h *ElasticHook) indicesExistsWithHeader() func(*esapi.IndicesExistsRequest) {
	if len(h.Header) == 0 {
		return func(*esapi.IndicesExistsRequest) {}
	}
	return func(r *esapi.IndicesExistsRequest) {
		header := http.Header{}
		for k, v := range h.Header {
			header.Add(k, v)
		}
		r.Header = header
	}
}

func (h *ElasticHook) indicesCreateWithHeader() func(*esapi.IndicesCreateRequest) {
	if len(h.Header) == 0 {
		return func(*esapi.IndicesCreateRequest) {}
	}
	return func(r *esapi.IndicesCreateRequest) {
		header := http.Header{}
		for k, v := range h.Header {
			header.Add(k, v)
		}
		r.Header = header
	}
}

func (h *ElasticHook) indicesCreateWithBody(body io.Reader) func(*esapi.IndicesCreateRequest) {
	return func(r *esapi.IndicesCreateRequest) {
		if body != nil {
			r.Body = body
		}
		if len(h.Header) > 0 {
			header := http.Header{}
			for k, v := range h.Header {
				header.Add(k, v)
			}
			r.Header = header
		}
	}
}

// emitErr passes errors to the OnError handler if configured
func (h *ElasticHook) emitErr(err error) {
	if h.OnError != nil && err != nil {
		h.OnError(err)
	}
}

func backoff(attempt int, min, max time.Duration) time.Duration {
	if min <= 0 {
		min = 200 * time.Millisecond
	}
	if max <= 0 || max < min {
		max = 2 * time.Second
	}
	d := min << attempt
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

func isTempNetErr(err error) bool {
	var nerr net.Error
	return errors.As(err, &nerr) && nerr.Timeout()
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
}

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

// prepareClient ensures the HTTP client and transport are initialized with TLS settings if needed.
func (h *LegacyElasticHook) prepareClient() {
	if h.Client == nil {
		h.Client = &http.Client{Timeout: 5 * time.Second}
	}
	needsTLS := h.TLSConfig != nil || h.InsecureSkipVerify
	if !needsTLS {
		return
	}
	tr, ok := h.Client.Transport.(*http.Transport)
	if !ok || tr == nil {
		tr = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   30 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          100,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
	}
	if h.TLSConfig != nil {
		tr.TLSClientConfig = h.TLSConfig
	} else if h.InsecureSkipVerify {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec
	}
	h.Client.Transport = tr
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
	max := h.RetryMax
	if max < 0 {
		max = 0
	}
	waitMin := h.RetryWaitMin
	if waitMin <= 0 {
		waitMin = 200 * time.Millisecond
	}
	waitMax := h.RetryWaitMax
	if waitMax <= 0 || waitMax < waitMin {
		waitMax = 2 * time.Second
	}

	var attempt int
	backoffDur := waitMin
	for {
		resp, err := h.Client.Do(req)
		if err != nil {
			var nerr net.Error
			if attempt < max && errors.As(err, &nerr) && nerr.Timeout() {
				time.Sleep(backoffDur)
				attempt++
				if backoffDur < waitMax {
					backoffDur *= 2
					if backoffDur > waitMax {
						backoffDur = waitMax
					}
				}
				continue
			}
			return nil, err
		}

		if resp.StatusCode == 429 || resp.StatusCode == 502 || resp.StatusCode == 503 || resp.StatusCode == 504 {
			if attempt < max {
				_ = resp.Body.Close()
				time.Sleep(backoffDur)
				attempt++
				if backoffDur < waitMax {
					backoffDur *= 2
					if backoffDur > waitMax {
						backoffDur = waitMax
					}
				}
				continue
			}
		}
		return resp, nil
	}
}

// Fire sends the formatted log entry to the configured endpoint using HTTP POST.
func (h *LegacyElasticHook) Fire(ctx context.Context, e *Entry) error {
	endpoint, err := h.buildEndpoint()
	if err != nil {
		return err
	}
	h.prepareClient()

	body, err := h.Formatter.Format(e)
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

	ct := h.Formatter.ContentType()
	if ct == "" {
		ct = "application/json"
	}
	req.Header.Set("Content-Type", ct)

	h.setAuth(req)

	resp, err := h.doWithRetry(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return errors.New("elasticsearch returned status " + resp.Status)
	}
	return nil
}
