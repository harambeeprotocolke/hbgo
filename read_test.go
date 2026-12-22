package hbgo

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func singleLeafProof(key, value string) (Proof, [32]byte) {
	kh := sha256.Sum256([]byte(key))
	vh := sha256.Sum256([]byte(value))
	h := leafDigest(&kh, &vh)
	return Proof{Key: []byte(key), Present: true, Value: []byte(value), Root: h}, h
}

func TestVerifyProofSingleLeaf(t *testing.T) {
	p, root := singleLeafProof("greeting", "hello")
	if !VerifyProof(&p, root) {
		t.Fatal("valid single-leaf proof did not verify")
	}
	p.Value = []byte("tampered")
	if VerifyProof(&p, root) {
		t.Fatal("tampered value verified")
	}
}

func TestVerifyProofNonInclusion(t *testing.T) {
	var zero [32]byte
	p := Proof{Key: []byte("absent"), Present: false, LeafDepth: 0}
	if !VerifyProof(&p, zero) {
		t.Fatal("empty-tree non-inclusion proof did not verify")
	}
	// An occupant that is the requested key is a membership claim, not a
	// non-inclusion witness.
	kh := sha256.Sum256([]byte("absent"))
	vh := sha256.Sum256([]byte("v"))
	p.OccupantPath = &kh
	p.OccupantValue = &vh
	if VerifyProof(&p, zero) {
		t.Fatal("occupant equal to the requested key verified as non-inclusion")
	}
}

func TestVerifyProofBranch(t *testing.T) {
	// Two keys with opposite first hash bits, one on each side of the root.
	leftKey, rightKey := "", ""
	for i := 0; leftKey == "" || rightKey == ""; i++ {
		cand := string(rune('a' + i%26)) + string(rune('a'+i/26%26))
		kh := sha256.Sum256([]byte(cand))
		if bitAt(&kh, 0) == 0 && leftKey == "" {
			leftKey = cand
		} else if bitAt(&kh, 0) == 1 && rightKey == "" {
			rightKey = cand
		}
		if i > 10000 {
			t.Fatal("could not find keys with opposite first bits")
		}
	}
	kl := sha256.Sum256([]byte(leftKey))
	kr := sha256.Sum256([]byte(rightKey))
	vl := sha256.Sum256([]byte("L"))
	vr := sha256.Sum256([]byte("R"))
	hl := leafDigest(&kl, &vl)
	hr := leafDigest(&kr, &vr)
	root := branchDigest(&hl, &hr)

	// Proof for the left-hand key: sibling is the right leaf at depth 0.
	p := Proof{Key: []byte(leftKey), Present: true, Value: []byte("L"),
		Root: root, LeafDepth: 1, Siblings: [][32]byte{hr}}
	if !VerifyProof(&p, root) {
		t.Fatal("branch proof did not verify")
	}
	// Wrong sibling fails.
	bad := p
	bad.Siblings = [][32]byte{hl}
	if VerifyProof(&bad, root) {
		t.Fatal("proof with wrong sibling verified")
	}
}

func TestReadKeyVerifiesAndForwardsHeaders(t *testing.T) {
	p, root := singleLeafProof("greeting", "hello")
	payload := map[string]any{
		"key":    "greeting",
		"value":  []byte("hello"),
		"proof":  p,
		"root":   root,
		"height": 42,
	}
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/key" || r.URL.Query().Get("process") != "app" {
			t.Errorf("unexpected request %s", r.URL)
		}
		calls++
		if calls == 1 {
			if r.Header.Get("X-HB-Wallet") != "wallet" || r.Header.Get("X-HB-ReadPass") != "pass" {
				t.Errorf("read headers not forwarded: %v", r.Header)
			}
		}
		_ = json.NewEncoder(w).Encode(payload)
	}))
	defer srv.Close()

	c := New(srv.URL)
	res, err := c.ReadKey(context.Background(), "app", "greeting", WithWallet("wallet"), WithReadPass("pass"))
	if err != nil {
		t.Fatalf("ReadKey: %v", err)
	}
	if string(res.Value) != "hello" || !res.Present() || res.Height != 42 {
		t.Fatalf("unexpected read result: %+v", res)
	}

	// A served value that does not match the proof is rejected.
	payload["value"] = []byte("forged")
	_, err = c.ReadKey(context.Background(), "app", "greeting")
	if err == nil {
		t.Fatal("tampered read was accepted")
	}
}

func TestRegistryDecodes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"anchor":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"registry_root":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"entries":[{"id":"app","module":"kv","mothers":["m1","m2"],"primary":"m1","children":1,"storage_term":1,"mother_target":2,"min_mothers":1,"fee_policy":"owner"}]}`))
	}))
	defer srv.Close()

	reg, err := New(srv.URL).Registry(context.Background())
	if err != nil {
		t.Fatalf("Registry: %v", err)
	}
	if len(reg.Entries) != 1 || reg.Entries[0].ID != "app" || reg.Entries[0].Mothers[0] != "m1" {
		t.Fatalf("unexpected registry: %+v", reg)
	}
	if reg.Anchor[0] != 1 {
		t.Fatalf("anchor not decoded: %+v", reg.Anchor)
	}
}
