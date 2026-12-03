# Xboard-Node Otter v1.13-otter.10

Xray and sing-box now apply the same panel-managed routing library. Both kernels verify the manifest and original GeoSite and GeoIP DAT files by SHA-256.

- Ordered block and direct routes can combine geographic tags, GeoSite attribute filters, domains, IP addresses and CIDRs. Domain conditions are checked first. Destination IP conditions match any resolved address.
- Nodes report the applied library version, revision and errors to the panel. If an update fails, the running node keeps its last working routes. Verified assets and the saved route configuration also support offline recovery.
- The source includes the route-library packaging command and integration tests that exercise both embedded kernels. Older panels can use the built-in sing-box CN block lists.

Linux amd64 and arm64 assets include the node, xbctl, install.sh and SHA256SUMS. Use --version v1.13-otter.10 with the installer to select this release.
