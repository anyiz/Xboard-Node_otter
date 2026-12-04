# Xboard-Node Otter v1.13-otter.12

This release adds panel-authorized updates for shared GeoSite and GeoIP rules on Xray and sing-box.

- Nodes advertise `route_library_capability: 2`. With `route_library.manual` enabled, an ordinary poll or reconnect can apply verified files from disk. A new download requires a panel-issued `manual_update_id`.
- Logical nodes and separate processes sharing an installation config root reuse the same verified manifest and DAT files. Each logical node applies its own rules and reports its active version, revision and update result.
- A failed update preserves the last working routes while user synchronization continues. A fresh update UUID permits a retry. An existing installation can reuse verified files from its previous node cache. A fresh installation with no usable cache or saved routes needs an initial authorization.
- Panels that omit the manual setting retain the automatic update behavior.

Linux amd64 and arm64 assets include the node, xbctl, install.sh and SHA256SUMS. Use `--version v1.13-otter.12` with the installer to select this release.
