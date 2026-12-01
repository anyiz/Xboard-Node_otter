# Xboard-Node Otter v1.13-otter.9

This release improves Xray VLESS Vision downloads and TCP connection retries. Existing node configuration and panel credentials remain compatible.

- Vision can recover the TCP socket after optional PROXY v2 parsing and switch to direct forwarding at a TLS record boundary even when the record spans multiple reads. The same listener accepts authenticated connections with and without a PROXY header.
- Linux bulk downloads start with splice. On sustained high-speed transfers the node compares splice and buffered copying on that connection. Both paths report traffic during transfer. Per-user download limits also apply to large writes.
- When Xray Freedom explicitly resolves a TCP destination to multiple IP addresses, a failed attempt tries another distinct address within the shared five-attempt budget. An explicit refusal with an available alternative skips backoff.
- Optional connection timing logs cover the TCP listener and Freedom outbound. Enable them with `XRAY_CONNECTION_TIMING=1` and `kernel.log_level: info`.

Linux amd64 and arm64 assets include the node, `xbctl`, `install.sh` and `SHA256SUMS`. Pass `--version v1.13-otter.9` to the installer to select the binaries for this release.
