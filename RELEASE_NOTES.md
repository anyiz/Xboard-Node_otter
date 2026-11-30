# Xboard-Node Otter v1.13-otter.8

Authenticates connections locally with the node's last synchronized credentials. Established and new connections using those credentials keep working when the panel is slow or disconnected. The first startup still needs its initial configuration and credential snapshot.

Removes device lease requests and per-user device count admission checks. PROXY v2 source detection remains available on the original supported TCP listeners. The node reports complete authenticated source snapshots over HTTP and WebSocket, including unchanged and empty snapshots. The panel can deduplicate the sources across nodes and use them for alerts.

The node advertises `X-Device-Policy: v4` for optional source telemetry. Legacy `strict` and `proxy_limit` requests fall back to optional source telemetry. User authentication, routing, bandwidth limits, and traffic reporting remain available.

The release includes Linux amd64 and arm64 builds of the node and `xbctl`, `install.sh`, and `SHA256SUMS`. Pass `--version v1.13-otter.8` to the installer to pin the binaries to this release.
