// Package hbgo is the official Go SDK for the Harambee Protocol.
//
// It provides a typed HTTP client for interacting with Harambee nodes:
//
//   - Submit transactions to a process's primary mother
//   - Deploy new processes with configurable mother sets
//   - Check transaction confirmation status
//   - Query node status and process state
//   - Manage dynamic mother scaling
//   - Graceful shutdown with mempool transfer
//
// Usage:
//
//	client := hbgo.New("https://node.harambee.net")
//	defer client.Close()
//
//	// Submit a transaction
//	resp, err := client.Submit(ctx, &hbgo.SubmitRequest{
//		Process: "my-process-id",
//		Data:    "set greeting=Hello",
//		Fee:     1_000_000_000_000_000, // 1 mHB
//	})
//
//	// Wait for confirmation
//	confirmed, err := client.WaitCommitted(ctx, resp.ID, 30*time.Second)
//
//	// Deploy a new process
//	deploy, err := client.Deploy(ctx, &hbgo.DeployRequest{
//		ID:       "my-process",
//		Mothers:  []string{"node1-address", "node2-address"},
//		Children: 3,
//	})
package hbgo

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Client is the Harambee SDK client.
type Client struct {
	BaseURL string
	hc      *http.Client

	// primaryCache memoizes process → primary route for a short window so a
	// burst of submits does not pay a GET /primary on every call. It is
	// refreshed on a connection failure or a not-primary response.
	mu           sync.Mutex
	primaryCache map[string]primaryCacheEntry
}

type primaryCacheEntry struct {
	info primaryInfo
	at   time.Time
}

const primaryCacheTTL = 30 * time.Second

// New creates a new Harambee SDK client.
// The baseURL should be the node's HTTPS address (e.g., "https://node.harambee.net").
// Self-signed certs are accepted for local development.
func New(baseURL string) *Client {
	return &Client{
		BaseURL:      strings.TrimRight(baseURL, "/"),
		primaryCache: map[string]primaryCacheEntry{},
		hc: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
		},
	}
}

// NewWithHTTPClient creates a client with a custom http.Client.
// Use this when you need full control over TLS, timeouts, or transport.
func NewWithHTTPClient(baseURL string, hc *http.Client) *Client {
	return &Client{
		BaseURL:      strings.TrimRight(baseURL, "/"),
		primaryCache: map[string]primaryCacheEntry{},
		hc:           hc,
	}
}

// Close closes the underlying HTTP client transport.
func (c *Client) Close() {
	c.hc.CloseIdleConnections()
}

// ── Transaction Submission ──────────────────────────────────────────────

// SubmitRequest is the payload for Submit. RequestID is the client
// idempotency key: reuse the same value when retrying one logical submission
// and the node reconstructs the SAME message id instead of signing a second
// message. If empty, Submit generates one.
type SubmitRequest struct {
	Process  string `json:"process"`
	Data     string `json:"data"`
	Fee      uint64 `json:"fee,omitempty"`
	Priority uint8  `json:"priority,omitempty"`
	USSD     bool   `json:"ussd,omitempty"`
	// Children raises the verification dial for this message above the
	// process's spawn-time floor. Zero keeps the process floor.
	Children  uint8  `json:"children,omitempty"`
	RequestID string `json:"request_id,omitempty"`
}

// SubmitResponse is returned after a successful submission.
type SubmitResponse struct {
	ID string
}

// UnmarshalJSON accepts both wire forms in use: the canonical `msg_id` hex
// string and the legacy `id` field, which is either a hex string or the raw
// 32-byte JSON array the core encodes.
func (r *SubmitResponse) UnmarshalJSON(b []byte) error {
	var raw struct {
		MsgID string          `json:"msg_id"`
		ID    json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	if raw.MsgID != "" {
		r.ID = raw.MsgID
		return nil
	}
	var s string
	if err := json.Unmarshal(raw.ID, &s); err == nil {
		r.ID = s
		return nil
	}
	var arr []uint8
	if err := json.Unmarshal(raw.ID, &arr); err == nil {
		r.ID = hex.EncodeToString(arr)
		return nil
	}
	return fmt.Errorf("submit response has no message id")
}

// NotPrimaryError is returned when the write reached a node that is not the
// process's primary mother. The write was NOT signed or admitted there.
// PrimaryID is the primary's stable nodeID / mother key and PrimaryURL the
// dialable endpoint; resubmit the same request there (same RequestID).
type NotPrimaryError struct {
	Process    string
	Primary    string
	PrimaryID  string
	PrimaryURL string
	SelfID     string
	SelfURL    string
}

func (e *NotPrimaryError) Error() string {
	where := e.PrimaryID
	if where == "" {
		where = e.Primary
	}
	if e.PrimaryURL != "" {
		where = where + " (" + e.PrimaryURL + ")"
	}
	return fmt.Sprintf("not the primary mother for process %q: primary is %s; resubmit there", e.Process, where)
}

// primaryInfo is the GET /primary answer: who the node believes the
// process's primary mother is, and whether that is itself.
type primaryInfo struct {
	Primary    string `json:"primary"`
	PrimaryID  string `json:"primary_id"`
	PrimaryURL string `json:"primary_url"`
	Self       string `json:"self"`
	SelfURL    string `json:"self_url"`
	IsSelf     bool   `json:"isSelf"`
	Applied    uint64 `json:"applied"`
	Granted    uint64 `json:"granted"`
}

// Primary resolves the process's primary mother route. It is a read: no
// signature and no execution. The result is cached briefly.
func (c *Client) Primary(ctx context.Context, processID string) (*primaryInfo, error) {
	c.mu.Lock()
	if e, ok := c.primaryCache[processID]; ok && time.Since(e.at) < primaryCacheTTL {
		info := e.info
		c.mu.Unlock()
		return &info, nil
	}
	c.mu.Unlock()

	var out primaryInfo
	if err := c.getJSON(ctx, "/primary?process="+processID, &out); err != nil {
		return nil, fmt.Errorf("primary: %w", err)
	}
	c.mu.Lock()
	c.primaryCache[processID] = primaryCacheEntry{info: out, at: time.Now()}
	c.mu.Unlock()
	return &out, nil
}

func (c *Client) cachePrimary(processID, url string) {
	if url == "" {
		return
	}
	c.mu.Lock()
	info := c.primaryCache[processID].info
	info.PrimaryURL = url
	c.primaryCache[processID] = primaryCacheEntry{info: info, at: time.Now()}
	c.mu.Unlock()
}

// Submit posts a transaction to the process's primary mother. It pre-resolves
// /primary so the normal path is one hop; if the node answers 421 (moved or
// stale cache), it follows that answer ONCE, resubmitting the same request id
// to the primary URL. It never fans out to several mothers.
func (c *Client) Submit(ctx context.Context, req *SubmitRequest) (*SubmitResponse, error) {
	if req.RequestID == "" {
		id, err := newRequestID()
		if err != nil {
			return nil, fmt.Errorf("submit: request id: %w", err)
		}
		req.RequestID = id
	}

	base := c.BaseURL
	if info, err := c.Primary(ctx, req.Process); err == nil && info != nil {
		if info.IsSelf {
			base = c.BaseURL
		} else if info.PrimaryURL != "" {
			base = info.PrimaryURL
		}
	}

	out, err := c.submitAt(ctx, base, req)
	if err == nil {
		return out, nil
	}
	var np *NotPrimaryError
	if errors.As(err, &np) && np.PrimaryURL != "" && np.PrimaryURL != base {
		c.cachePrimary(req.Process, np.PrimaryURL)
		out, err = c.submitAt(ctx, np.PrimaryURL, req)
		if err == nil {
			return out, nil
		}
	}
	return nil, fmt.Errorf("submit: %w", err)
}

func (c *Client) submitAt(ctx context.Context, base string, req *SubmitRequest) (*SubmitResponse, error) {
	var out SubmitResponse
	// Async ack: the API returns the message id immediately. The caller polls
	// /tx/status (or uses SubmitWithRetry) for confirmation; waiting up to
	// three minutes inside the submit call is what made client timeouts look
	// like failures and triggered duplicate retries.
	if err := c.postJSONTo(ctx, base, "/api/v1/submit?async=1", req, &out); err != nil {
		return nil, err
	}
	if out.ID == "" {
		return nil, fmt.Errorf("node returned no message id")
	}
	return &out, nil
}

// newRequestID generates the client idempotency key (128-bit random hex).
func newRequestID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// ── Process Deployment ──────────────────────────────────────────────────

// DeployRequest is the payload for Deploy. Every field the deploy endpoint
// accepts is exposed; zero values keep the node's defaults.
type DeployRequest struct {
	ID                 string   `json:"id,omitempty"`
	Name               string   `json:"name,omitempty"`
	Children           uint8    `json:"children,omitempty"`
	MotherTarget       uint8    `json:"mother_target,omitempty"`
	Mothers            []string `json:"mothers,omitempty"`
	PrimaryMother      string   `json:"primary_mother,omitempty"`
	ModuleFormat       string   `json:"module_format,omitempty"`
	AutoScale          bool     `json:"auto_scale,omitempty"`
	MinMothers         uint8    `json:"min_mothers,omitempty"`
	MaxMothers         uint16   `json:"max_mothers,omitempty"`
	ScaleUpThreshold   int      `json:"scale_up_threshold,omitempty"`
	ScaleDownThreshold int      `json:"scale_down_threshold,omitempty"`
	ScaleCooldownSec   uint32   `json:"scale_cooldown_sec,omitempty"`
	ScaleCost          uint64   `json:"scale_cost,omitempty"`
	// FeePolicy is "owner" or "sender". Empty keeps the owner-pays default.
	FeePolicy string `json:"fee_policy,omitempty"`
}

// DeployResponse is returned after a successful deployment.
type DeployResponse struct {
	TxID string `json:"-"`
	Fee  uint64 `json:"fee"`
}

// UnmarshalJSON accepts the txid as a hex string or the raw 32-byte JSON
// array the core encodes.
func (r *DeployResponse) UnmarshalJSON(b []byte) error {
	var raw struct {
		TxID json.RawMessage `json:"txid"`
		Fee  uint64          `json:"fee"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	r.Fee = raw.Fee
	var s string
	if err := json.Unmarshal(raw.TxID, &s); err == nil {
		r.TxID = s
		return nil
	}
	var arr []uint8
	if err := json.Unmarshal(raw.TxID, &arr); err == nil {
		r.TxID = hex.EncodeToString(arr)
	}
	return nil
}

// Deploy creates a new process on the node.
// If ID is empty, a unique process ID is auto-generated (hb1... format).
// Mothers is optional — if nil, the mesh auto-selects via the hash ring.
func (c *Client) Deploy(ctx context.Context, req *DeployRequest) (*DeployResponse, error) {
	var out DeployResponse
	if err := c.postJSON(ctx, "/api/v1/deploy", req, &out); err != nil {
		return nil, fmt.Errorf("deploy: %w", err)
	}
	return &out, nil
}

// ── Transaction Status ──────────────────────────────────────────────────

// TxStatus is the status of a transaction.
type TxStatus struct {
	MsgID     string `json:"msg_id"`
	Status    string `json:"status"`
	Committed bool   `json:"committed"`
}

// TxStatus queries whether a transaction has been committed.
// Returns the commit status — if not committed, the sender should retry on another mother.
func (c *Client) TxStatus(ctx context.Context, msgID string, processID string) (*TxStatus, error) {
	url := fmt.Sprintf("/tx/status?id=%s", msgID)
	if processID != "" {
		url += "&process=" + processID
	}
	var out TxStatus
	if err := c.getJSON(ctx, url, &out); err != nil {
		return nil, fmt.Errorf("tx status: %w", err)
	}
	return &out, nil
}

// WaitCommitted polls until a transaction is committed or the timeout expires.
func (c *Client) WaitCommitted(ctx context.Context, msgID string, timeout time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		status, err := c.TxStatus(ctx, msgID, "")
		if err != nil {
			return false, err
		}
		if status.Committed {
			return true, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return false, fmt.Errorf("tx %s not committed within %s", msgID, timeout)
}

// SubmitWithRetry implements the Scenario 2 sender-side confirmation loop:
// 1. Submit to primary node
// 2. If primary is dead, discover mothers via /mothers/who and retry
// 3. Poll /tx/status for confirmation
// 4. If not confirmed, retry on next available mother
// Returns the message ID and whether it was committed.
func (c *Client) SubmitWithRetry(ctx context.Context, req *SubmitRequest, opts ...RetryOption) (string, bool, error) {
	cfg := defaultRetryConfig()
	for _, o := range opts {
		o(&cfg)
	}

	// Submit is already primary-routed and follows a 421 once. It never fans
	// out: a second submission of the same logical request is exactly how two
	// messages (and two executions) are created.
	resp, err := c.Submit(ctx, req)
	if err != nil {
		return "", false, err
	}
	msgID := resp.ID

	// Poll for confirmation on the node that admitted it; if that node is
	// unreachable, fall back to this client's base node (the committed log
	// gossips to the mesh). No second submission.
	base := c.BaseURL
	if info, perr := c.Primary(ctx, req.Process); perr == nil && info != nil && !info.IsSelf && info.PrimaryURL != "" {
		base = info.PrimaryURL
	}
	deadline := time.Now().Add(cfg.Timeout)
	for time.Now().Before(deadline) {
		if st, serr := c.txStatusAt(ctx, base, msgID, req.Process); serr == nil && st.Committed {
			return msgID, true, nil
		}
		if base != c.BaseURL {
			if st, serr := c.TxStatus(ctx, msgID, req.Process); serr == nil && st.Committed {
				return msgID, true, nil
			}
		}
		select {
		case <-ctx.Done():
			return msgID, false, ctx.Err()
		case <-time.After(cfg.PollInterval):
		}
	}
	return msgID, false, nil
}

func (c *Client) txStatusAt(ctx context.Context, base, msgID, processID string) (*TxStatus, error) {
	path := "/tx/status?id=" + msgID
	if processID != "" {
		path += "&process=" + processID
	}
	var out TxStatus
	if err := c.getJSONAt(ctx, base, path, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type RetryConfig struct {
	Timeout      time.Duration
	PollInterval time.Duration
	MaxRetries   int
}

type RetryOption func(*RetryConfig)

func defaultRetryConfig() RetryConfig {
	return RetryConfig{
		Timeout:      30 * time.Second,
		PollInterval: 500 * time.Millisecond,
		MaxRetries:   3,
	}
}

// WithTimeout sets the total confirmation timeout.
func WithTimeout(d time.Duration) RetryOption { return func(c *RetryConfig) { c.Timeout = d } }

// WithPollInterval sets the poll interval.
func WithPollInterval(d time.Duration) RetryOption {
	return func(c *RetryConfig) { c.PollInterval = d }
}

// WithMaxRetries sets how many times to try other mothers.
func WithMaxRetries(n int) RetryOption { return func(c *RetryConfig) { c.MaxRetries = n } }

// discoverMothers queries /mothers/who and returns the mother list.
func (c *Client) discoverMothers(ctx context.Context, processID string) ([]MotherInfo, error) {
	return c.MothersWho(ctx, processID)
}

// ── Node Status ─────────────────────────────────────────────────────────

// ProcessStatus is the per-process portion of a node's status. Replicated
// reports whether this node is a mother of the process (and thus serves its
// reads locally); a process may be known from the registry without being
// replicated here.
type ProcessStatus struct {
	Replicated   bool     `json:"replicated"`
	Children     uint8    `json:"children"`
	MotherTarget uint8    `json:"mother_target"`
	Mothers      []string `json:"mothers"`
	MotherCount  int      `json:"mother_count"`
	Term         uint64   `json:"term"`
	Balance      uint64   `json:"balance"`
	AppliedSlot  uint64   `json:"applied_slot"`
}

// NodeStatus is the live status of a Harambee node. Processes includes every
// process the node knows about from the registry, not only those it replicates.
type NodeStatus struct {
	ID             string                   `json:"id"`
	NodeID         string                   `json:"node_id"`
	Addr           string                   `json:"addr"`
	Owner          string                   `json:"owner"`
	ChainRoot      [32]byte                 `json:"chain_root"`
	MempoolPending int                      `json:"mempool_pending"`
	Processes      map[string]ProcessStatus `json:"processes"`
}

// Status fetches the node's live status.
func (c *Client) Status(ctx context.Context) (*NodeStatus, error) {
	var out NodeStatus
	if err := c.getJSON(ctx, "/api/v1/status", &out); err != nil {
		return nil, fmt.Errorf("status: %w", err)
	}
	return &out, nil
}

// ── Process State ───────────────────────────────────────────────────────

// StateResponse is the canonical state fingerprint of a process.
type StateResponse struct {
	Fingerprint string `json:"fingerprint"`
}

// State fetches a process's state fingerprint from the node. This endpoint is
// LOCAL by design: it reports the state this node replicates, and a node that
// does not mother the process answers 503. For a read that works on any node
// and is verified client-side, use ReadKey.
func (c *Client) State(ctx context.Context, processID string) (string, error) {
	var out StateResponse
	if err := c.getJSON(ctx, "/api/v1/state/"+processID, &out); err != nil {
		return "", fmt.Errorf("state: %w", err)
	}
	return out.Fingerprint, nil
}

// ── Mother Management ───────────────────────────────────────────────────

// MotherInfo describes a mother's participation in a process.
type MotherInfo struct {
	Address   string `json:"address"`
	ID        string `json:"id,omitempty"`
	URL       string `json:"url,omitempty"`
	Applied   uint64 `json:"applied"`
	Granted   uint64 `json:"granted"`
	IsSelf    bool   `json:"is_self"`
	IsPrimary bool   `json:"is_primary"`
}

// MothersWho lists all mothers for a process. The node returns
// {process, primary, primary_id, primary_url, mothers}; older nodes may have
// returned a bare array, so both shapes are accepted.
func (c *Client) MothersWho(ctx context.Context, processID string) ([]MotherInfo, error) {
	var wrapped struct {
		Mothers []MotherInfo `json:"mothers"`
	}
	if err := c.getJSON(ctx, "/mothers/who?process="+processID, &wrapped); err == nil && wrapped.Mothers != nil {
		return wrapped.Mothers, nil
	}
	var out []MotherInfo
	if err := c.getJSON(ctx, "/mothers/who?process="+processID, &out); err != nil {
		return nil, fmt.Errorf("mothers who: %w", err)
	}
	return out, nil
}

// AddMother dynamically adds a mother to a running process.
// The new mother receives a MotherNotify and starts participating.
func (c *Client) AddMother(ctx context.Context, processID, motherAddr string) error {
	body, _ := json.Marshal(map[string]string{"process": processID, "mother": motherAddr})
	var out struct{ OK bool }
	if err := c.postJSON(ctx, "/api/v1/add-mother", body, &out); err != nil {
		return fmt.Errorf("add mother: %w", err)
	}
	return nil
}

// RemoveMother dynamically removes a mother from a running process.
func (c *Client) RemoveMother(ctx context.Context, processID, motherAddr string) error {
	body, _ := json.Marshal(map[string]string{"process": processID, "mother": motherAddr})
	var out struct{ OK bool }
	if err := c.postJSON(ctx, "/api/v1/remove-mother", body, &out); err != nil {
		return fmt.Errorf("remove mother: %w", err)
	}
	return nil
}

// ── Mempool ─────────────────────────────────────────────────────────────

// PendingEntry is a single pending transaction in the mempool.
type PendingEntry struct {
	Process string `json:"process"`
	Data    string `json:"data"`
	Fee     uint64 `json:"fee"`
}

// MempoolPending returns all pending transactions for a process.
func (c *Client) MempoolPending(ctx context.Context, processID string) ([]PendingEntry, error) {
	var out []PendingEntry
	if err := c.getJSON(ctx, "/mempool/pending?process="+processID, &out); err != nil {
		return nil, fmt.Errorf("mempool pending: %w", err)
	}
	return out, nil
}

// ── Graceful Shutdown ───────────────────────────────────────────────────

// ShutdownResponse is the result of a graceful shutdown request.
type ShutdownResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
}

// Shutdown triggers a graceful shutdown on the node.
// The mempool is transferred to secondaries before stopping.
func (c *Client) Shutdown(ctx context.Context) (*ShutdownResponse, error) {
	var out ShutdownResponse
	if err := c.postJSON(ctx, "/shutdown", nil, &out); err != nil {
		return nil, fmt.Errorf("shutdown: %w", err)
	}
	return &out, nil
}

// ── Burst Drain ─────────────────────────────────────────────────────────

// BurstDrain triggers an immediate drain of all pending txs.
func (c *Client) BurstDrain(ctx context.Context) error {
	var out struct{ OK bool }
	if err := c.postJSON(ctx, "/api/v1/burst-drain", nil, &out); err != nil {
		return fmt.Errorf("burst drain: %w", err)
	}
	return nil
}

// ── Memory Stats ────────────────────────────────────────────────────────

// MemStats returns the node's memory snapshot (Go heap + RSS).
func (c *Client) MemStats(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	if err := c.getJSON(ctx, "/api/v1/mem", &out); err != nil {
		return nil, fmt.Errorf("mem stats: %w", err)
	}
	return out, nil
}

// ── Peers ───────────────────────────────────────────────────────────────

// PeerList is the list of known peers from a node.
type PeerList struct {
	ID    string   `json:"id"`
	Addr  string   `json:"addr"`
	Peers []string `json:"peers"`
}

// Peers returns the node's peer list.
func (c *Client) Peers(ctx context.Context) (*PeerList, error) {
	var out PeerList
	if err := c.getJSON(ctx, "/peers", &out); err != nil {
		return nil, fmt.Errorf("peers: %w", err)
	}
	return &out, nil
}

// ── HTTP Helpers ────────────────────────────────────────────────────────

func (c *Client) postJSON(ctx context.Context, path string, body any, out any) error {
	return c.postJSONTo(ctx, c.BaseURL, path, body, out)
}

func (c *Client) postJSONTo(ctx context.Context, base, path string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(b)
	} else {
		reader = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(req, out)
}

func (c *Client) getJSON(ctx context.Context, path string, out any) error {
	return c.getJSONAt(ctx, c.BaseURL, path, out)
}

func (c *Client) getJSONAt(ctx context.Context, base, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+path, nil)
	if err != nil {
		return err
	}
	return c.do(req, out)
}

func (c *Client) do(req *http.Request, out any) error {
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusMisdirectedRequest {
			var body struct {
				Error      string `json:"error"`
				Process    string `json:"process"`
				Primary    string `json:"primary"`
				PrimaryID  string `json:"primary_id"`
				PrimaryURL string `json:"primary_url"`
				Self       string `json:"self"`
				SelfURL    string `json:"self_url"`
			}
			if json.Unmarshal(raw, &body) == nil && body.Error == "not_primary" {
				return &NotPrimaryError{
					Process:    body.Process,
					Primary:    body.Primary,
					PrimaryID:  body.PrimaryID,
					PrimaryURL: body.PrimaryURL,
					SelfID:     body.Self,
					SelfURL:    body.SelfURL,
				}
			}
		}
		return fmt.Errorf("%s %s: %d %s", req.Method, req.URL.Path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}
