# Pinned kernel source

These two directories are source copies of the upstream forks already referenced by this project's `go.mod` before the strict device lease change:

- `sing-box`: `github.com/cedar2025/sing-box` revision `2e665cb7e295`, Go module version `v1.14.0-alpha.2.0.20260316103356-2e665cb7e295`. The TCP listener parses the PROXY header before TLS and keeps optional source claims separate from socket metadata.
- `xray-core`: `github.com/cedar2025/Xray-core` revision `f47935539965`, Go module version `v0.0.0-20260409213332-f47935539965`. The raw TCP transport and inbound worker carry source claims separately from socket metadata and preserve normal listener bindings. Vision can recover the underlying socket for splice after the optional PROXY reader has replayed its prefetched bytes. The Mux path provides source telemetry for authenticated carriers, including XUDP reattachments.

Their original `LICENSE` files are retained. The root `go.mod` replaces the imported modules with these directories so Docker and normal builds use the same patched code. When updating either dependency, reapply and test the downstream PROXY and telemetry changes before changing the module version.

The Xray Freedom TCP outbound retries up to five times under a shared 16-second cancellation timer. Backoff stops on cancellation. Custom DNS resolvers and transports that do not consume the dial context can finish later. The timer stops once dialing succeeds. Keep the per-user download writer on limited connections and the bounded Linux splice accounting on unlimited connections. Each completed MiB updates the counters during transfer and the final partial chunk is counted on exit.

On the Vision downlink, TLS record boundaries are tracked across reads. After TLS 1.3 recognition, the writer can finish a split application record inside the padded stream, send the direct command, and forward the remaining bytes in order. The Linux direct TCP path starts with splice. For streams that forward 8 MiB in 32 ms or less, it compares three pairs of 16 MiB transfers on that connection. It keeps a pooled 32 KiB copy buffer only when buffered writes win at least two pairs and take over 10% less total time. Both methods share the same live accounting and half-close behavior.

When Freedom resolves a TCP destination explicitly, it starts with a random answer. After a failed dial it tries distinct remaining IPs from that answer set before resolving again. A refused connection with an untried IP skips backoff. Candidate addresses are local to the current connection and share its five-attempt budget.
