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

## Relayed TCP source telemetry

Nodes advertise `X-Device-Policy: v4`. Enable source telemetry through the machine discovery policy `optional`, the single-node configuration flag `optional_proxy_source: true`, or the local setting `kernel.device_policy_mode: optional`. Legacy lease settings (`strict`, `proxy_limit`, `strict_device_leases`, and `proxy_device_limit`) only enable optional source telemetry during rollout. The separate `compatible` trusted-relay policy remains available.

Optional source detection uses the existing listener for native TCP VLESS, VMess, Trojan and Shadowsocks with either kernel. Sing-box also supports TCP AnyTLS, SOCKS and HTTP. Ordinary clients can continue connecting to the same address and port without sending a header. UDP and other transports keep their existing behavior.

The node authenticates connections with its last synchronized credentials and applies no device count limit. Panel availability and report delivery do not enter the connection path. In optional mode the socket peer continues to drive ACLs and routing. A PROXY v2 source on a public socket is a claim from the sender. The control plane can aggregate these claims across nodes and alert administrators.

Headerless connections and complete LOCAL, UNSPEC or TCP headers with unspecified addresses follow the ordinary credential check and produce no source claim. Invalid or truncated frames are rejected. REST sends the full authenticated source snapshot as `metrics.optional_proxy_sources`. WebSocket sends it in `node.status` data, with `node_id` for machine nodes. Reports continue for unchanged and empty snapshots. The legacy `alive` and `online` reports retain their socket-based behavior.

## Xray TCP timing

To diagnose connection setup, start the node with `XRAY_CONNECTION_TIMING=1` and `kernel.log_level: info`. Native TCP logs optional PROXY detection and REALITY negotiation when used. Freedom logs elapsed time from the inbound worker to outbound setup, DNS events when available, dial completion, and arrival of the first target bytes. The inbound worker interval can include lazy TLS, protocol authentication, and routing. Client-side timings also include the relay and delivery back to the client. Leave timing disabled for throughput measurements.

## Extensions

- Custom routes: [docs-custom-routes.md](docs-custom-routes.md)
- Custom outbounds: [docs-custom-outbounds.md](docs-custom-outbounds.md)
- DNS providers (ACME DNS-01): [docs-dns-providers.md](docs-dns-providers.md)

## License

MPL-2.0.
