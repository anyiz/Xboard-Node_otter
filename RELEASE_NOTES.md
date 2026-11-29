# Xboard-Node Otter v1.13-otter.6

Adds panel-managed, per-credential device limits for native TCP connections relayed with PROXY v2. After authentication, the node leases the declared source IP through the panel. The same credential and IP share a device slot across nodes and streams. When the limit is full, a new IP is denied while existing connections continue.

Clients keep using the existing address, port, and credentials. Connections without a source claim still authenticate and carry traffic, and they do not count toward the PROXY device limit. The socket peer remains the source for routing and ACLs. PROXY v2 on a public listener carries a source claim without authenticating the relay or verifying the address.

The node advertises `X-Device-Policy: v5`. A matching panel can enable `proxy_limit` in machine discovery or set `proxy_device_limit: true` for a standalone panel-managed node. The running node reports `proxy_device_limit_active` and sends admitted source IPs in its device snapshot. Xray and sing-box support native TCP VLESS, VMess, Trojan, and Shadowsocks. Sing-box also supports TCP AnyTLS, SOCKS, and HTTP. Existing UDP, strict, and compatible behavior remains available.

Assets include Linux amd64 and arm64 builds of the node and `xbctl`, `install.sh`, and `SHA256SUMS`. Use `--version v1.13-otter.6` to pin an installation or upgrade.
