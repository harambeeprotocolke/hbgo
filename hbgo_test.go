//go:build integration

package hbgo

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"testing"
	"time"

	"github.com/harambee/harambee-core/consensus"
	"github.com/harambee/harambee-core/crypto/keys"
	"github.com/harambee/harambee-core/node"
)

// startTestNode starts an in-process Harambee node on a random port and
// returns the node, its URL, and a cleanup function.
func startTestNode(t *testing.T, name string, peers []string) (*node.Node, string, func()) {
	t.Helper()
	kp, err := keys.Generate(nil)
	if err != nil {
		t.Fatal(err)
	}
	reg := consensus.NewRegistry(1000)
	reg.Stake(kp.Address(), 5000)

	opts := node.Options{
		Addr:          "127.0.0.1:0",
		StakeRegistry: reg,
	}
	if len(peers) > 0 {
		opts.Peers = peers
	}
	n, err := node.New(name, kp, opts)
	if err != nil {
		t.Fatal(err)
	}
	n.MeshRing()
	n.Start(context.Background())

	// The node exposes its address after Start.
	addr := n.Address()
	// addr is like "127.0.0.1:PORT" — wrap in HTTPS for the SDK.
	url := "https://" + addr

	return n, url, func() { n.Close() }
}

func TestHBGOIntegration(t *testing.T) {
	// Start 3 nodes in a mesh.
	n1, url1, cleanup1 := startTestNode(t, "sdk-n1", nil)
	defer cleanup1()
	_, url2, cleanup2 := startTestNode(t, "sdk-n2", []string{n1.Address()})
	defer cleanup2()
	_, url3, cleanup3 := startTestNode(t, "sdk-n3", []string{n1.Address()})
	defer cleanup3()

	// Full mesh.
	n1.AddPeer(url2)
	n1.AddPeer(url3)

	// Let the mesh settle.
	time.Sleep(2 * time.Second)

	ctx := context.Background()
	client := New(url1)
	defer client.Close()

	// ── Test 1: Status ──────────────────────────────────────────────
	t.Run("Status", func(t *testing.T) {
		st, err := client.Status(ctx)
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if st.ID == "" {
			t.Fatal("status returned empty ID")
		}
		t.Logf("✅ Node ID: %s", st.ID)
	})

	// ── Test 2: Deploy ──────────────────────────────────────────────
	t.Run("Deploy", func(t *testing.T) {
		deploy, err := client.Deploy(ctx, &DeployRequest{
			ID:       "sdk-test-proc",
			Children: 0,
			Mothers:  []string{n1.Address(), n2Addr(url2), n3Addr(url3)},
		})
		if err != nil {
			t.Fatalf("deploy: %v", err)
		}
		if deploy.TxID == "" {
			t.Fatal("deploy returned empty txid")
		}
		t.Logf("✅ Deployed process: %s (fee: %d)", deploy.TxID, deploy.Fee)
	})

	// Wait for process to propagate.
	time.Sleep(3 * time.Second)

	// ── Test 3: Submit + Confirm ────────────────────────────────────
	t.Run("SubmitAndConfirm", func(t *testing.T) {
		resp, err := client.Submit(ctx, &SubmitRequest{
			Process: "sdk-test-proc",
			Data:    "set greeting=Hello from hbgo",
			Fee:     1_000_000_000_000_000,
		})
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
		if resp.ID == "" {
			t.Fatal("submit returned empty ID")
		}
		t.Logf("✅ TX submitted: %s", resp.ID[:16]+"...")

		// Wait for commit.
		confirmed, err := client.WaitCommitted(ctx, resp.ID, 30*time.Second)
		if err != nil {
			t.Fatalf("wait committed: %v", err)
		}
		if !confirmed {
			t.Fatal("tx not committed within timeout")
		}
		t.Log("✅ TX committed!")
	})

	// ── Test 4: Mothers ─────────────────────────────────────────────
	t.Run("MothersWho", func(t *testing.T) {
		mothers, err := client.MothersWho(ctx, "sdk-test-proc")
		if err != nil {
			t.Fatalf("mothers who: %v", err)
		}
		if len(mothers) == 0 {
			t.Fatal("no mothers found for process")
		}
		t.Logf("✅ Process has %d mothers", len(mothers))
	})

	// ── Test 5: Peers ──────────────────────────────────────────────
	t.Run("Peers", func(t *testing.T) {
		pl, err := client.Peers(ctx)
		if err != nil {
			t.Fatalf("peers: %v", err)
		}
		t.Logf("✅ Node %s has %d peers", pl.ID, len(pl.Peers))
	})

	// ── Test 6: Submit multiple txs ─────────────────────────────────
	t.Run("SubmitMultiple", func(t *testing.T) {
		var ids []string
		for i := 0; i < 10; i++ {
			resp, err := client.Submit(ctx, &SubmitRequest{
				Process: "sdk-test-proc",
				Data:    fmt.Sprintf("set batch%d=value%d", i, i),
				Fee:     1_000_000_000_000_000,
			})
			if err != nil {
				t.Fatalf("submit %d: %v", i, err)
			}
			ids = append(ids, resp.ID)
		}
		t.Logf("✅ Submitted 10 txs, waiting for all to commit...")

		for i, id := range ids {
			confirmed, err := client.WaitCommitted(ctx, id, 30*time.Second)
			if err != nil {
				t.Fatalf("wait committed %d: %v", i, err)
			}
			if !confirmed {
				t.Fatalf("tx %d not committed", i)
			}
		}
		t.Log("✅ All 10 txs committed!")
	})

	// Suppress unused import.
	_ = log.Default()
	_ = http.DefaultClient
}

// n2Addr extracts the address from a URL like "https://127.0.0.1:PORT".
func n2Addr(url string) string {
	// In tests, the node address is embedded in the URL.
	// For the mothers list we need the raw addr.
	// We use a helper to strip the scheme.
	return url[len("https://"):]
}

func n3Addr(url string) string {
	return url[len("https://"):]
}
