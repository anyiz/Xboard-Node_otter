# Pinned kernel source

These two directories are source copies of the upstream forks already referenced by this project's `go.mod` before the strict device lease change:

- `sing-box`: `github.com/cedar2025/sing-box` revision `2e665cb7e295`, Go module version `v1.14.0-alpha.2.0.20260316103356-2e665cb7e295`. The TCP listener parses the PROXY header before TLS and keeps optional source claims separate from socket metadata.
- `xray-core`: `github.com/cedar2025/Xray-core` revision `f47935539965`, Go module version `v0.0.0-20260409213332-f47935539965`. The raw TCP transport and inbound worker carry source claims separately from socket metadata and preserve normal listener bindings. Vision can recover the underlying socket for splice after the optional PROXY reader has replayed its prefetched bytes. The Mux path provides source telemetry for authenticated carriers, including XUDP reattachments.

Their original `LICENSE` files are retained. The root `go.mod` replaces the imported modules with these directories so Docker and normal builds use the same patched code. When updating either dependency, reapply and test the downstream PROXY and telemetry changes before changing the module version.

Preserve the sing-box route reload patch. New rules bind to the candidate rule sets before publication. In-flight matches can finish against the previous inline sets. Run `TestPanelCNReload` and `TestPanelCNLiveTCP` after changing the router or refreshing the snapshots below.

Ordinary panel block routes accept `geosite:cn` and `geoip:cn` together or separately. Domain matches reject before DNS. For GeoIP, any matching destination address returned by the node resolver rejects the whole request. Earlier terminal custom rules still take priority. Existing sessions stay open when only these routes change. The node loads the following binary snapshots on demand from its executable, without runtime downloads or a shared database. Rebuild to refresh them.

Those embedded snapshots serve older panels. A panel sending `route_library` selects its pinned, digest-verified Loyalsoldier DAT release for both kernels. The descriptor carries `version`, `manifest_url`, `manifest_sha256` and `revision`. Rule order follows the panel. Each tagged block/direct row checks its domain conditions first, then tests any resolved destination IP. GeoSite attribute names joined with `@` must all occur on the same domain entry. A DNS lookup failure on a shared IP condition blocks the request. Xray carries checked addresses to dispatch and limits Freedom retries to those addresses. Keep the Xray router's transactional replacement and the sing-box staging patch when updating the forks.

To reproduce a bundle, download `geosite.dat` and `geoip.dat` from the same tagged Loyalsoldier/v2ray-rules-dat release and verify the release checksums. Run `go run ./cmd/route-library -version TAG -in DAT_DIRECTORY -out NEW_DIRECTORY`. This writes the original DATs, a manifest and a zip of sing-box SRS files for every nonempty base tag and single GeoSite attribute. Both node adapters derive their selected conditions directly from the verified DATs, including multi-attribute intersections. To exercise real nodes against the bundle, set `OTTER_ROUTE_LIBRARY_DIR` to its directory and run `go test -race -count=1 -tags "with_quic with_utls with_wireguard with_acme with_clash_api" -run TestRouteLibraryRealKernels ./internal/service`.

| File in `internal/kernel/singbox/rules` | Data source | SHA-256 |
| --- | --- | --- |
| `geoip-cn.srs` | [SagerNet sing-geoip](https://raw.githubusercontent.com/SagerNet/sing-geoip/rule-set/geoip-cn.srs) | `29ed29ad2fee7a60dc1a94d73d6812a277e02aff46822689c8368be9caf45ed8` |
| `geosite-cn.srs` | [SagerNet sing-geosite](https://raw.githubusercontent.com/SagerNet/sing-geosite/rule-set/geosite-cn.srs) | `dba2a592486e3f150f6f626d0feb5b3396ef4d4494b6a3eb9906a294bc7dede8` |

The Xray Freedom TCP outbound retries up to five times under a shared 16-second cancellation timer. Backoff stops on cancellation. Custom DNS resolvers and transports that do not consume the dial context can finish later. The timer stops once dialing succeeds. Keep the per-user download writer on limited connections and the bounded Linux splice accounting on unlimited connections. Each completed MiB updates the counters during transfer and the final partial chunk is counted on exit.

On the Vision downlink, TLS record boundaries are tracked across reads. After TLS 1.3 recognition, the writer can finish a split application record inside the padded stream, send the direct command, and forward the remaining bytes in order. The Linux direct TCP path starts with splice. For streams that forward 8 MiB in 32 ms or less, it compares three pairs of 16 MiB transfers on that connection. It keeps a pooled 32 KiB copy buffer only when buffered writes win at least two pairs and take over 10% less total time. Both methods share the same live accounting and half-close behavior.

When Freedom resolves a TCP destination explicitly, it starts with a random answer. After a failed dial it tries distinct remaining IPs from that answer set before resolving again. A refused connection with an untried IP skips backoff. Candidate addresses are local to the current connection and share its five-attempt budget.
