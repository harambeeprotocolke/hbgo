# hbgo — Go SDK for Harambee Protocol

Official Go client library for the [Harambee Protocol](https://github.com/harambeeprotocolke).

## Install

```bash
go get github.com/harambeeprotocolke/hbgo
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    "github.com/harambeeprotocolke/hbgo"
)

func main() {
    client := hbgo.New("https://node.harambee.net")
    defer client.Close()

    ctx := context.Background()

    // Deploy a process with 3 mothers
    deploy, err := client.Deploy(ctx, &hbgo.DeployRequest{
        Mothers:  []string{"node1-addr", "node2-addr", "node3-addr"},
        Children: 3,
    })
    if err != nil {
        log.Fatal(err)
    }
    fmt.Println("Process deployed:", deploy.TxID)

    // Submit a transaction (routed to the process's primary mother)
    resp, err := client.Submit(ctx, &hbgo.SubmitRequest{
        Process: deploy.TxID,
        Data:    "set greeting=Hello World",
        Fee:     1_000_000_000_000_000, // 1 mHB
    })
    if err != nil {
        log.Fatal(err)
    }
    fmt.Println("TX submitted:", resp.ID)

    // Wait for confirmation
    confirmed, err := client.WaitCommitted(ctx, resp.ID, 30*time.Second)
    if err != nil {
        log.Fatal(err)
    }
    if confirmed {
        fmt.Println("✅ Transaction committed!")
    }
}
```

## API Reference

### Constructors

| Function | Description |
|----------|-------------|
| `New(baseURL string) *Client` | Create a new client. Accepts self-signed certs for local development. |
| `NewWithHTTPClient(baseURL string, hc *http.Client) *Client` | Create a client with a custom `*http.Client` (for example, a pinned TLS config). |
| `Close()` | Release idle connections. |

### Client Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `Primary(ctx, processID)` | `*PrimaryInfo`, `error` | Resolve the process's primary mother route |
| `Submit(ctx, req)` | `*SubmitResponse`, `error` | Submit a transaction (routes to the primary, follows one 421) |
| `SubmitWithRetry(ctx, req, opts...)` | `string`, `bool`, `error` | Submit once and poll until committed; options `WithTimeout`, `WithPollInterval`, `WithMaxRetries` |
| `SubmitTx(ctx, msg, fee, requestID)` | `*TxResponse`, `error` | Post a pre-signed message to `POST /api/v1/tx` |
| `Deploy(ctx, req)` | `*DeployResponse`, `error` | Deploy a new process |
| `TxStatus(ctx, msgID, processID)` | `*TxStatus`, `error` | Check transaction status |
| `WaitCommitted(ctx, msgID, timeout)` | `bool`, `error` | Poll until committed |
| `Status(ctx)` | `*NodeStatus`, `error` | Get node live status |
| `State(ctx, processID)` | `string`, `error` | Get process state fingerprint |
| `ReadKey(ctx, process, key, opts...)` | `*KeyResponse`, `error` | Fetch a value with a Merkle proof and verify it locally; options `WithWallet`, `WithReadPass`, `WithNodeID` |
| `Registry(ctx)` | `*Registry`, `error` | Fetch the mesh-wide process registry |
| `MothersWho(ctx, processID)` | `[]MotherInfo`, `error` | List all mothers for a process |
| `AddMother(ctx, processID, addr)` | `error` | Add a mother dynamically |
| `RemoveMother(ctx, processID, addr)` | `error` | Remove a mother dynamically |
| `MempoolPending(ctx, processID)` | `[]PendingEntry`, `error` | List pending transactions |
| `BurstDrain(ctx)` | `error` | Trigger immediate drain |
| `Shutdown(ctx)` | `*ShutdownResponse`, `error` | Graceful shutdown with mempool transfer |
| `Peers(ctx)` | `*PeerList`, `error` | Get peer list |
| `MemStats(ctx)` | `map[string]any`, `error` | Get memory stats |

`VerifyProof(p *Proof, root [32]byte) bool` checks a proof against a root without
contacting a node. `ReadKey` already does this for you.

`SubmitRequest` fields: `Process`, `Data`, `Fee`, `Priority`, `USSD`, `Children`,
`RequestID`. `DeployRequest` fields include `ID`, `Name`, `Children`, `Mothers`,
`PrimaryMother`, `ModuleFormat`, `AutoScale`, `MinMothers`, `MaxMothers`,
`FeePolicy`, and the autoscaler bounds.

## Verified reads

```go
res, err := client.ReadKey(ctx, "hb", "greeting", hbgo.WithWallet("hb1..."))
if err != nil {
    var re *hbgo.ReadError
    if errors.As(err, &re) {
        log.Printf("read rejected: %d %s (retry after %s)", re.StatusCode, re.Body, re.RetryAfter)
    }
    log.Fatal(err)
}
if res.Present() {
    fmt.Println(string(res.Value))
}

reg, err := client.Registry(ctx)
if err == nil {
    fmt.Println(reg.Entries)
}
```

`ReadKey` verifies the sparse-Merkle proof and binds the value to the proven
value. An absent key is a valid non-inclusion proof (`res.Present() == false`),
not an error. Optional options: `WithWallet(addr)` (paying wallet header),
`WithReadPass(pass)` (signed read pass header), `WithNodeID(id)` (O(1) routing
hint). `ReadError` carries `StatusCode`, `Body`, and `RetryAfter` for
402/429/503 responses.

## Primary routing and safe retries

A process's writes are owned by exactly one node: its **primary mother**.
`Submit` resolves `GET /primary`, posts the write there with a generated
`request_id`, and returns after the node accepts it (async ack). If the node
answers `421 Misdirected Request`, the SDK follows `primary_id`/`primary_url`
**once**, resubmitting the same `request_id` — it never fans out to several
mothers, which is what turns one logical submission into two executions.
`NotPrimaryError` carries the primary route fields.

Use `WaitCommitted` or `SubmitWithRetry` for confirmation. When retrying one
logical submission yourself, reuse the same `RequestID` so the node
reconstructs the same message id.

## HTTPS

All nodes serve HTTPS by default. The default client accepts self-signed
certificates for local development. For production, use valid Let's Encrypt
certificates.

```go
// With custom TLS config
import "crypto/tls"
import "net/http"

client := hbgo.NewWithHTTPClient("https://node.harambee.net", &http.Client{
    Transport: &http.Transport{
        TLSClientConfig: &tls.Config{
            MinVersion: tls.VersionTLS12,
        },
    },
})
```

## License

MIT
