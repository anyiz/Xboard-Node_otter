# Xboard-Node Otter

Node backend for [Xboard](https://github.com/cedar2025/Xboard). Supports `sing-box` / `xray-core` dual kernels.

> **Disclaimer**: This project is for educational and learning purposes only.

## Features

- Protocols: V2Ray family, Trojan, Shadowsocks, Hysteria2, TUIC, AnyTLS
- Sync: WebSocket push + REST polling dual channel
- User controls: speed limit, device limit, alive-IP tracking, hot update
- Deploy modes: node mode, machine mode, standalone mode
- Multi-instance: single process binding multiple panels / nodes

## Install

The installer and Linux binaries are published from [anyiz/Xboard-Node_otter](https://github.com/anyiz/Xboard-Node_otter/releases). By default the installer downloads this fork's latest Release. Use `--version TAG` to pin a particular release.

### Docker

```bash
docker run -d --restart=always --network=host \
  -e apiHost=https://panel.com -e apiKey=TOKEN -e nodeID=1 \
  ghcr.io/anyiz/xboard-node_otter:latest
```

### Installer (Linux systemd)

```bash
# Node mode
curl -fsSL https://raw.githubusercontent.com/anyiz/Xboard-Node_otter/dev/install.sh | \
  sudo bash -s -- --mode node --panel https://panel.example.com --token TOKEN --node-id 1

# Machine mode
curl -fsSL https://raw.githubusercontent.com/anyiz/Xboard-Node_otter/dev/install.sh | \
  sudo bash -s -- --mode machine --panel https://panel.example.com --token TOKEN --machine-id 1
```

## xbctl

Run `xbctl` after installation for help. Common commands:

```bash
xbctl list                          # list all instances
xbctl status                        # running status
xbctl bind add-node --panel URL --token TOKEN --node-id 1
xbctl bind add-machine --panel URL --token TOKEN --machine-id 1
xbctl bind remove-node --panel URL --node-id 1
xbctl service restart
```

## Configuration

Legacy single-panel config is fully compatible. Appending bindings auto-migrates to `instances` format. See `config.yml.example`.

## Relayed TCP source telemetry and device limits

Nodes advertise `X-Device-Policy: v5`. Machine nodes use `device_policy.mode: proxy_limit` from discovery. Directly panel-managed nodes use `proxy_device_limit: true` from REST or `sync.config`; that flag also enables PROXY v2 detection. The existing `optional` policy and `optional_proxy_source` flag enable display-only telemetry. Explicit `strict` and `compatible` policies take precedence. Local configuration can still select `kernel.device_policy_mode: optional`.

Optional source detection uses the existing listener for native TCP VLESS, VMess, Trojan and Shadowsocks with either kernel. Sing-box also supports TCP AnyTLS, SOCKS and HTTP. Ordinary clients can continue connecting to the same address and port without sending a header. UDP and other transports keep their existing behavior.

In `proxy_limit` mode, after protocol authentication the node starts one lease per TCP carrier for the admitted ticket and its declared IP. Multiple streams or carriers with the same ticket and IP share a device slot. The panel decides the limit across nodes, renews leases, and rejects new distinct IPs when the ticket is full. A lease denial or an unavailable authority rejects a connection with a source claim. Raw PROXY v2 on a public listener does not authenticate the relay or verify the declared address. The socket peer continues to drive ACLs and routing.

Headerless connections and complete LOCAL, UNSPEC or TCP headers with unspecified addresses follow the ordinary credential check. They can carry traffic without a lease or device IP. Invalid or truncated frames are rejected. A running v5 admission path reports `proxy_device_limit_active: true` and acknowledges a machine discovery revision. Its `alive`, device reports and `optional_proxy_sources` contain active admitted claims, including an empty snapshot after the last lease closes. Display-only mode uses claims only in `optional_proxy_sources` and retains its original socket-based device reporting. REST carries status fields under `metrics`. WebSocket carries them directly in `node.status` data, with `node_id` for machine nodes.

## Extensions

- Custom routes: [docs-custom-routes.md](docs-custom-routes.md)
- Custom outbounds: [docs-custom-outbounds.md](docs-custom-outbounds.md)
- DNS providers (ACME DNS-01): [docs-dns-providers.md](docs-dns-providers.md)

## License

MPL-2.0.
