package hbgo

// Proof-carrying reads, registry discovery, and the signed write surface.
//
// The node's read API answers with the value AND a sparse-Merkle-tree proof
// that the value belongs to the state root, plus the height it was served at.
// ReadKey verifies that proof locally, so the serving node cannot lie about a
// value and a stale/rolled-back read is detectable. This is the architecture's
// trustless read path (GET /api/v1/key); the SDK never trusts a raw value.
//
// The registry is the one mesh-wide surface: every node can serve the process
// definitions and mother sets, including processes it does not replicate.
// Registry() fetches that view.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// ErrProofVerification is returned when a read's SMT proof does not reconstruct
// the claimed state root, or witnesses a different key than the one requested.
var ErrProofVerification = fmt.Errorf("hbgo: read proof failed verification")

// Proof is the sparse-Merkle-tree witness returned by a proof-carrying read.
// Wire names match the core's untagged struct encoding.
type Proof struct {
	Key           []byte     `json:"Key"`
	Present       bool       `json:"Present"`
	Value         []byte     `json:"Value"`
	Root          [32]byte   `json:"Root"`
	LeafDepth     uint8      `json:"LeafDepth"`
	Siblings      [][32]byte `json:"Siblings"`
	OccupantPath  *[32]byte  `json:"OccupantPath"`
	OccupantValue *[32]byte  `json:"OccupantValue"`
}

// KeyResponse is a verified proof-carrying read.
type KeyResponse struct {
	Key    string `json:"key"`
	Value  []byte `json:"value"`
	Proof  Proof  `json:"proof"`
	Root   [32]byte `json:"root"`
	Height int64  `json:"height"`
	NodeID string `json:"nodeId,omitempty"`
	Slot   uint64 `json:"slot,omitempty"`
}

// Present reports whether the key exists in the process state. An absent key is
// a valid non-inclusion proof, not an error.
func (r *KeyResponse) Present() bool { return r.Proof.Present }

// ReadOption configures one proof-carrying read.
type ReadOption func(*readOptions)

type readOptions struct {
	wallet   string
	readPass string
	nodeID   string
}

// WithWallet identifies the paying wallet to the serving node (X-HB-Wallet),
// moving the caller onto the paid read tier.
func WithWallet(addr string) ReadOption {
	return func(o *readOptions) { o.wallet = addr }
}

// WithReadPass attaches a signed read pass (X-HB-ReadPass). A valid pass
// bypasses the anonymous quota; an invalid one falls back to it.
func WithReadPass(pass string) ReadOption {
	return func(o *readOptions) { o.readPass = pass }
}

// WithNodeID passes the O(1) routing hint (the responding node's id from a
// previous read), so the next read goes straight to that mother.
func WithNodeID(id string) ReadOption {
	return func(o *readOptions) { o.nodeID = id }
}

// ReadError is a non-200 read response that callers may want to handle.
type ReadError struct {
	StatusCode int
	Body       string
	RetryAfter time.Duration
}

func (e *ReadError) Error() string {
	if e.RetryAfter > 0 {
		return fmt.Sprintf("read rejected: %d %s (retry after %s)", e.StatusCode, e.Body, e.RetryAfter)
	}
	return fmt.Sprintf("read rejected: %d %s", e.StatusCode, e.Body)
}

// ReadKey fetches a single state value with its Merkle proof and verifies the
// proof client-side against the root the response claims. It works on any node:
// a non-mother forwards the read one hop to the process's primary mother.
func (c *Client) ReadKey(ctx context.Context, process, key string, opts ...ReadOption) (*KeyResponse, error) {
	var o readOptions
	for _, fn := range opts {
		fn(&o)
	}
	q := url.Values{}
	q.Set("process", process)
	q.Set("key", key)
	if o.nodeID != "" {
		q.Set("nodeID", o.nodeID)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		strings.TrimRight(c.BaseURL, "/")+"/api/v1/key?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if o.wallet != "" {
		req.Header.Set("X-HB-Wallet", o.wallet)
	}
	if o.readPass != "" {
		req.Header.Set("X-HB-ReadPass", o.readPass)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		re := &ReadError{StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(raw))}
		if ra := resp.Header.Get("Retry-After"); ra != "" {
			if secs, err := time.ParseDuration(ra + "s"); err == nil {
				re.RetryAfter = secs
			}
		}
		return nil, re
	}
	var out KeyResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("read decode: %w", err)
	}
	if !bytes.Equal(out.Proof.Key, []byte(key)) {
		return nil, fmt.Errorf("%w: proof is for a different key", ErrProofVerification)
	}
	if out.Proof.Root != out.Root || !VerifyProof(&out.Proof, out.Root) {
		return nil, fmt.Errorf("%w: proof does not reconstruct root", ErrProofVerification)
	}
	// Bind the returned value to the proven one: a server that proves "hello"
	// but returns "forged" must be rejected. An absent key proves emptiness.
	if out.Proof.Present {
		if !bytes.Equal(out.Value, out.Proof.Value) {
			return nil, fmt.Errorf("%w: value does not match the proof", ErrProofVerification)
		}
	} else if len(out.Value) != 0 {
		return nil, fmt.Errorf("%w: non-inclusion proof carried a value", ErrProofVerification)
	}
	return &out, nil
}

// VerifyProof reports whether a proof reconstructs root. It needs no state and
// no trust in the server. It implements the core's compressed sparse Merkle
// tree: leaf = sha256(0x00||keyHash||valueHash), branch =
// sha256(0x01||left||right), empty child = 32 zero bytes.
func VerifyProof(p *Proof, root [32]byte) bool {
	if p == nil {
		return false
	}
	kh := sha256.Sum256(p.Key)
	var h [32]byte
	switch {
	case p.Present:
		vh := sha256.Sum256(p.Value)
		h = leafDigest(&kh, &vh)
	case p.OccupantPath != nil:
		if p.OccupantValue == nil || *p.OccupantPath == kh {
			return false
		}
		h = leafDigest(p.OccupantPath, p.OccupantValue)
	default:
		h = [32]byte{}
	}
	for i := range p.Siblings {
		depth := int(p.LeafDepth) - 1 - i
		if depth < 0 {
			return false
		}
		if bitAt(&kh, depth) == 0 {
			h = branchDigest(&h, &p.Siblings[i])
		} else {
			h = branchDigest(&p.Siblings[i], &h)
		}
	}
	return h == root
}

func bitAt(h *[32]byte, d int) int {
	return int(h[d>>3]>>(7-uint(d&7))) & 1
}

func leafDigest(keyHash, valueHash *[32]byte) [32]byte {
	var buf [65]byte
	buf[0] = 0x00
	copy(buf[1:], keyHash[:])
	copy(buf[33:], valueHash[:])
	return sha256.Sum256(buf[:])
}

func branchDigest(left, right *[32]byte) [32]byte {
	var buf [65]byte
	buf[0] = 0x01
	if left != nil {
		copy(buf[1:], left[:])
	}
	if right != nil {
		copy(buf[33:], right[:])
	}
	return sha256.Sum256(buf[:])
}

// ── Registry ────────────────────────────────────────────────────────────

// RegistryEntry is one process's registry record: config, not state.
type RegistryEntry struct {
	ID           string   `json:"id"`
	Name         string   `json:"name,omitempty"`
	Module       string   `json:"module"`
	ModuleID     [32]byte `json:"module_id"`
	Owner        [32]byte `json:"owner"`
	Children     uint8    `json:"children"`
	StorageTerm  uint8    `json:"storage_term"`
	MotherTarget uint8    `json:"mother_target"`
	MinMothers   uint8    `json:"min_mothers"`
	FeePolicy    string   `json:"fee_policy"`
	Mothers      []string `json:"mothers,omitempty"`
	Primary      string   `json:"primary,omitempty"`
	CfgHash      [32]byte `json:"cfg_hash"`
}

// Registry is the mesh-wide process registry view served by any node.
type Registry struct {
	Anchor       [32]byte        `json:"anchor"`
	RegistryRoot [32]byte        `json:"registry_root"`
	Entries      []RegistryEntry `json:"entries"`
}

// Registry fetches the process registry from this node. Every node can serve it,
// including for processes it does not replicate.
func (c *Client) Registry(ctx context.Context) (*Registry, error) {
	var out Registry
	if err := c.getJSON(ctx, "/registry", &out); err != nil {
		return nil, fmt.Errorf("registry: %w", err)
	}
	return &out, nil
}

// ── Signed write surface ────────────────────────────────────────────────

// TxResponse reports admission of a signed transaction.
type TxResponse struct {
	Accepted bool   `json:"accepted"`
	MsgID    string `json:"msg_id"`
	Error    string `json:"error"`
}

// SubmitTx posts a pre-signed message to the trustless write endpoint
// (POST /api/v1/tx). msg is the caller-signed types.Message envelope; the node
// verifies the signature and admits it. Use this when the caller holds the key
// (the architecture's signed-write path) rather than the node-signed Submit.
func (c *Client) SubmitTx(ctx context.Context, msg json.RawMessage, fee uint64, requestID string) (*TxResponse, error) {
	body := map[string]any{"msg": msg, "fee": fee}
	if requestID != "" {
		body["request_id"] = requestID
	}
	var out TxResponse
	if err := c.postJSON(ctx, "/api/v1/tx", body, &out); err != nil {
		return nil, fmt.Errorf("submit tx: %w", err)
	}
	return &out, nil
}
