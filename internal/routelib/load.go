package routelib

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/cedar2025/xboard-node/internal/config"
	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/panel"
	r "github.com/xtls/xray-core/app/router"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"
)

var downloads singleflight.Group

const (
	manifestTimeout = 30 * time.Second
	assetTimeout    = 5 * time.Minute
)

var httpClient = &http.Client{Transport: &http.Transport{
	Proxy:                 http.ProxyFromEnvironment,
	DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	TLSHandshakeTimeout:   10 * time.Second,
	ResponseHeaderTimeout: 25 * time.Second,
	IdleConnTimeout:       90 * time.Second,
	ForceAttemptHTTP2:     true,
}}

func verified(ctx context.Context, dir, legacyDir, location, digest string, limit int64, timeout time.Duration) ([]byte, error) {
	sum, err := hex.DecodeString(digest)
	if err != nil || len(sum) != sha256.Size {
		return nil, fmt.Errorf("invalid SHA-256 digest")
	}
	filename := filepath.Join(dir, hex.EncodeToString(sum))
	read := func(rd io.Reader) ([]byte, error) {
		b, err := io.ReadAll(io.LimitReader(rd, limit+1))
		if err != nil {
			return nil, err
		}
		hash := sha256.Sum256(b)
		if int64(len(b)) > limit || !bytes.Equal(hash[:], sum) {
			return nil, fmt.Errorf("size or SHA-256 mismatch for %s", digest)
		}
		return b, nil
	}
	readFile := func(name string) ([]byte, error) {
		f, err := os.Open(name)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		return read(f)
	}
	save := func(b []byte) error {
		if err := os.MkdirAll(dir, 0750); err != nil {
			return err
		}
		f, err := os.CreateTemp(dir, ".download-")
		if err != nil {
			return err
		}
		defer os.Remove(f.Name())
		_, werr := f.Write(b)
		cerr := f.Close()
		if werr != nil {
			return werr
		}
		if cerr != nil {
			return cerr
		}
		if err = os.Rename(f.Name(), filename); err != nil {
			return err
		}
		return nil
	}
	fromCache := func() ([]byte, error) {
		b, err := readFile(filename)
		if err == nil || legacyDir == dir {
			return b, err
		}
		old, legacyErr := readFile(filepath.Join(legacyDir, hex.EncodeToString(sum)))
		if legacyErr != nil {
			return nil, err
		}
		// A read-only upgrade can still run its verified local last-good rules.
		if err := save(old); err != nil && timeout != 0 {
			return nil, err
		}
		return old, nil
	}
	if timeout == 0 {
		return fromCache()
	}
	value, err, _ := downloads.Do(filename, func() (any, error) {
		if b, err := fromCache(); err == nil {
			return b, nil
		}
		requestCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, location, nil)
		if err != nil {
			return nil, err
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			if requestCtx.Err() != nil {
				return nil, fmt.Errorf("rule library download: %w", requestCtx.Err())
			}
			return nil, fmt.Errorf("rule library download failed")
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("rule library HTTP %d", resp.StatusCode)
		}
		b, err := read(resp.Body)
		if err != nil {
			if requestCtx.Err() != nil {
				return nil, fmt.Errorf("rule library download: %w", requestCtx.Err())
			}
			return nil, err
		}
		return b, save(b)
	})
	if err != nil {
		return nil, err
	}
	return value.([]byte), nil
}

func loadAssets(ctx context.Context, cfg config.KernelConfig, ref *panel.RouteLibrary, cachedOnly bool) (Manifest, map[string][]byte, error) {
	var m Manifest
	base := cfg.ConfigDir
	if ref.Manual && cfg.RouteCacheDir != "" {
		base = cfg.RouteCacheDir
	}
	if base == "" {
		return m, nil, fmt.Errorf("missing route library cache directory")
	}
	u, err := url.Parse(ref.ManifestURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil || ref.Version == "" || ref.Revision == "" {
		return m, nil, fmt.Errorf("invalid route_library descriptor")
	}
	dir := filepath.Join(base, "route-library")
	legacyDir := filepath.Join(cfg.ConfigDir, "route-library")
	manifestBudget, assetBudget := manifestTimeout, assetTimeout
	if cachedOnly {
		manifestBudget, assetBudget = 0, 0
	}
	manifest, err := verified(ctx, dir, legacyDir, u.String(), ref.ManifestSHA256, 4<<20, manifestBudget)
	if err != nil {
		return m, nil, fmt.Errorf("manifest: %w", err)
	}
	if err = json.Unmarshal(manifest, &m); err != nil {
		return m, nil, err
	}
	if m.Version != ref.Version {
		return m, nil, fmt.Errorf("route library version mismatch")
	}
	files := make(map[string][]byte, 2)
	for _, kind := range []string{"geosite", "geoip"} {
		file := m.Files[kind]
		rel, err := url.Parse(file.Path)
		if err != nil || rel.IsAbs() || rel.Host != "" || rel.RawQuery != "" || rel.Fragment != "" || rel.Path == "" || path.Clean(rel.Path) != rel.Path || strings.HasPrefix(rel.Path, "/") || strings.HasPrefix(rel.Path, "..") || strings.Contains(rel.Path, "\\") {
			return m, nil, fmt.Errorf("invalid manifest %s path", kind)
		}
		b, err := verified(ctx, dir, legacyDir, u.ResolveReference(rel).String(), file.SHA256, 96<<20, assetBudget)
		if err != nil {
			return m, nil, fmt.Errorf("%s: %w", kind, err)
		}
		files[kind] = b
	}
	return m, files, nil
}

// Prefetch verifies and caches the files without changing the running rules.
func Prefetch(ctx context.Context, cfg config.KernelConfig, ref *panel.RouteLibrary) error {
	if ref.Manual {
		return manualPrefetch(ctx, cfg, ref)
	}
	_, _, err := loadAssets(ctx, cfg, ref, false)
	return err
}

// CheckCached validates the last applied snapshot without attempting a download.
func CheckCached(cfg config.KernelConfig, ref *panel.RouteLibrary) error {
	_, _, err := loadAssets(context.Background(), cfg, ref, true)
	return err
}

// Prepare builds a private candidate without mutating the control-plane snapshot.
func Prepare(cfg config.KernelConfig, n *model.NodeSpec) (*model.NodeSpec, error) {
	if n.RouteLibrary == nil {
		return n, nil
	}
	m, files, err := loadAssets(context.Background(), cfg, n.RouteLibrary, n.RouteLibrary.Manual)
	if err != nil {
		return nil, err
	}
	index := map[string]map[string][]byte{}
	for _, kind := range []string{"geosite", "geoip"} {
		b := files[kind]
		index[kind], err = Index(b)
		if err != nil {
			return nil, err
		}
		if len(index[kind]) == 0 || len(m.Tags[kind]) == 0 {
			return nil, fmt.Errorf("empty %s library", kind)
		}
	}
	copy := *n
	copy.Routes = slices.Clone(n.Routes)
	for i := range copy.Routes {
		rule := &copy.Routes[i]
		usesTag := slices.ContainsFunc(rule.Match, func(s string) bool {
			s = strings.ToLower(strings.TrimSpace(s))
			return strings.HasPrefix(s, "geoip:") || strings.HasPrefix(s, "geosite:")
		})
		if !usesTag {
			continue
		}
		if rule.Action != "block" && rule.Action != "direct" {
			return nil, fmt.Errorf("route %d: shared tags require block or direct", rule.ID)
		}
		cond := new(model.LibraryMatch)
		for _, s := range rule.Match {
			if err := addMatch(s, cond, index, &m); err != nil {
				return nil, fmt.Errorf("route %d: %w", rule.ID, err)
			}
		}
		rule.Shared = cond
	}
	return &copy, nil
}

func addMatch(raw string, out *model.LibraryMatch, index map[string]map[string][]byte, m *Manifest) error {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	k, v, hasPrefix := strings.Cut(s, ":")
	k = strings.ToLower(k)
	if k == "geosite" || k == "geoip" {
		parts := strings.Split(strings.ToLower(v), "@")
		if !slices.Contains(m.Tags[k], parts[0]) {
			return fmt.Errorf("unknown %s tag %q", k, v)
		}
		entry := index[k][parts[0]]
		if entry == nil {
			return fmt.Errorf("missing %s:%s in DAT", k, parts[0])
		}
		var count int
		var err error
		if k == "geoip" {
			if len(parts) != 1 {
				return fmt.Errorf("GeoIP does not accept attributes")
			}
			count, err = Prefixes(entry, out)
		} else {
			var site r.GeoSite
			if err = proto.Unmarshal(entry, &site); err == nil {
				count, err = Domains(&site, parts[1:], out)
			}
		}
		if err != nil {
			return err
		}
		if count == 0 {
			return fmt.Errorf("empty %s:%s", k, v)
		}
		return nil
	}
	if ip, err := netip.ParseAddr(s); err == nil && ip.Zone() == "" {
		ip = ip.Unmap()
		out.CIDR = append(out.CIDR, netip.PrefixFrom(ip, ip.BitLen()).String())
		return nil
	}
	if p, err := netip.ParsePrefix(s); err == nil {
		out.CIDR = append(out.CIDR, p.Masked().String())
		return nil
	}
	if hasPrefix {
		if v == "" {
			return fmt.Errorf("empty %s condition", k)
		}
		switch k {
		case "regexp":
			if _, err := regexp.Compile(v); err != nil {
				return err
			}
			out.Regex = append(out.Regex, v)
		case "keyword":
			out.Keyword = append(out.Keyword, strings.ToLower(v))
		case "domain", "full":
			v = strings.ToLower(strings.TrimSuffix(v, "."))
			if !validDomain(v) {
				return fmt.Errorf("invalid domain %q", v)
			}
			if k == "full" {
				out.Full = append(out.Full, v)
			} else {
				out.Suffix = append(out.Suffix, v)
			}
		default:
			return fmt.Errorf("unsupported condition %q", s)
		}
		return nil
	}
	s = strings.ToLower(strings.TrimSuffix(strings.TrimPrefix(s, "*."), "."))
	if !validDomain(s) {
		return fmt.Errorf("invalid domain or CIDR %q", s)
	}
	out.Suffix = append(out.Suffix, s)
	return nil
}

func validDomain(name string) bool {
	if len(name) == 0 || len(name) > 253 {
		return false
	}
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
				return false
			}
		}
	}
	return true
}
