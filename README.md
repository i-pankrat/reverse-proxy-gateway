# Reverse L4 Proxy Gateway & Android Agent SDK

[Русская версия](README.ru.md)

Minimal reverse L4 proxy prototype: a client sends `HTTP CONNECT` to the gateway (`cmd/gateway`), the gateway opens a multiplexed stream to the agent (`pkg/agentsdk`), and the agent establishes a TCP connection to the target `host:port` and bidirectionally proxies the raw TCP stream.

## Running & Verification

Locally (Go 1.27+):
```bash
# Terminal 1 — gateway
go run ./cmd/gateway -proxy-addr :8080 -agent-addr :9000 -token dev-secret

# Terminal 2 — CLI wrapper over the agent SDK
go run ./cmd/agent -endpoint 127.0.0.1:9000 -token dev-secret

# Terminal 3 — test with curl
curl -v -x http://localhost:8080 https://example.com
```

Or via Docker Compose: `docker compose up --build` and `curl -v -x http://localhost:8080 https://example.com`.  
Tests with the race detector: `go test -race ./...`. Android `.aar` build: `make android` (`gomobile bind -target=android ... ./pkg/agentsdk`).

## Architectural Decisions

- **Multiplexer — `hashicorp/yamux`:** implements `net.Conn`, provides window-based backpressure and keepalive without unnecessary complexity. A new valid agent connection replaces the previous session (closing the old one) so the gateway does not get stuck on half-open TCP sessions.
- **Protocol (`internal/protocol`):** `\n`-delimited line framing with a 1 KB length limit and non-buffering reads: `AUTH <token>\n` → `OK\n`/`ERR UNAUTHORIZED\n` before starting yamux; `<host:port>\n` → `OK\n`/`ERR BUSY\n`/`ERR DIAL\n` per stream.
- **`Agent.Start(token, endpoint string) error` behavior:** **blocking** — synchronously returns connection/authentication errors and runs the `AcceptStream()` loop until `Stop()` (returning `nil` on graceful shutdown). In Kotlin, call it on `Dispatchers.IO`, while `Stop()` thread-safely closes the session and waits for all goroutines to exit.
- **Not included in the prototype:** TLS/mTLS between the agent and gateway (in production — `tls.Dial` with certificate pinning) and auto-reconnect (in production — a loop with exponential backoff + jitter wired to `ConnectivityManager`).

## Top 4 Production Challenges on Android

1. **OS background restrictions, battery, and service lifecycle**
   - **Description:** Android restricts networking in Doze Mode, OEM ROMs kill background processes, the `dataSync` FGS type is capped at 6 hours on Android 15, and a frequent keepalive (`15s`) or a blocking `Stop()` on the Main thread hurts battery life and Android Vitals (ANR / `onTimeout()`).
   - **Approach:** Run a `Foreground Service` with an appropriate type (`specialUse`) and a visible notification (with user approval); call `Start()`/`Stop()` strictly on `Dispatchers.IO` with a hard drain timeout (<= 2s); use adaptive keepalive (45–90s) and memory/stream limits for low-end devices.

2. **Unstable mobile networks and disconnects**
   - **Description:** On network handoff (Wi-Fi/LTE/5G) or CGNAT timeout, an old TCP socket hangs without `RST`, non-standard ports are blocked by firewalls, and TCP packet loss stalls all multiplexed streams (Head-of-Line blocking).
   - **Approach:** Serve the gateway on port `443` and move to **QUIC** (Connection Migration across IP changes, no TCP HoL blocking) with fallback to TLS/TCP/443; add auto-reconnect (exponential backoff + jitter) and immediate reconnect triggered by `ConnectivityManager.NetworkCallback`.

3. **Security and SSRF**
   - **Description:** Without encryption, traffic and the auth token are exposed; a static token can easily be extracted from an APK; without IP filtering, the agent exposes the user's home LAN (`127.0.0.1`, `192.168.0.0/16`).
   - **Approach:** Mandatory TLS 1.3 / mTLS + certificate pinning; two-tier authentication (`partner_id` + Bootstrap API + Play Integrity → short-lived JWT); private/loopback IP filtering in `net.Dialer.Control` (protecting against SSRF and DNS rebinding).

4. **Multiple apps with the SDK on one device**
   - **Description:** Multiple partner apps embedding the SDK on the same phone compete for battery and sockets, yet duplicates cannot be blocked by IP alone because hundreds of distinct devices share one IP behind carrier CGNAT.
   - **Approach:** Server-side coordination — reply with `STANDBY <TTL>` to duplicate instances on the same device (so the secondary app sleeps without reconnect storms) while enforcing a shared stream and bandwidth cap per public IP.
