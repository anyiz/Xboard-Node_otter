# Xboard-Node Otter v1.13-otter.11

This release fixes shared-route updates on slow connections, including `geosite: context deadline exceeded` while reading a DAT file.

- GeoSite and GeoIP downloads each have up to five minutes. The manifest retains its 30-second limit.
- The node fetches new assets in the background. Existing routes keep serving traffic while downloads are in progress or fail.
- Xray and sing-box switch to the requested revision after verifying the manifest and both DAT files by SHA-256. The last applied snapshot can be restored from verified local files on restart.

Linux amd64 and arm64 assets include the node, xbctl, install.sh and SHA256SUMS. Use `--version v1.13-otter.11` with the installer to select this release.
