// Command route-library packages two original, pinned Loyalsoldier DAT assets.
package main

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/cedar2025/xboard-node/internal/routelib"
	"github.com/sagernet/sing-box/common/srs"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	r "github.com/xtls/xray-core/app/router"
	"google.golang.org/protobuf/proto"
)

func main() {
	version := flag.String("version", "", "upstream release tag")
	in := flag.String("in", "", "directory with the original geoip.dat and geosite.dat")
	out := flag.String("out", "", "new bundle directory")
	flag.Parse()
	if err := publish(*version, *in, *out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func publish(version, in, out string) error {
	if version == "" || in == "" || out == "" {
		return fmt.Errorf("require -version, -in and -out")
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		return fmt.Errorf("output must be a new directory")
	}
	stage, err := os.MkdirTemp(filepath.Dir(out), ".route-library-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	m := routelib.Manifest{Version: version, Files: map[string]routelib.File{}, Tags: map[string][]string{}, Attributes: map[string][]string{}}
	f, err := os.Create(filepath.Join(stage, "sing-box.zip"))
	if err != nil {
		return err
	}
	defer f.Close()
	z := zip.NewWriter(f)
	for _, kind := range []string{"geosite", "geoip"} {
		name := kind + ".dat"
		b, err := os.ReadFile(filepath.Join(in, name))
		if err != nil {
			return err
		}
		index, err := routelib.Index(b)
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(stage, name), b, 0644); err != nil {
			return err
		}
		m.Files[kind] = routelib.File{Path: name, SHA256: fmt.Sprintf("%x", sha256.Sum256(b))}
		names := make([]string, 0, len(index))
		for name := range index {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, tag := range names {
			entry := index[tag]
			var site r.GeoSite
			attrs := []string{""}
			if kind == "geosite" {
				if err := proto.Unmarshal(entry, &site); err != nil {
					return err
				}
				seen := map[string]bool{}
				for _, d := range site.Domain {
					for _, a := range d.Attribute {
						key := strings.ToLower(a.Key)
						if key != "" && !seen[key] {
							attrs = append(attrs, key)
							seen[key] = true
						}
					}
				}
				sort.Strings(attrs)
				if len(attrs) > 1 {
					m.Attributes[tag] = attrs[1:]
				}
			}
			for _, a := range attrs {
				var cond model.LibraryMatch
				var n int
				var err error
				label := tag
				if kind == "geoip" {
					n, err = routelib.Prefixes(entry, &cond)
				} else {
					var filter []string
					if a != "" {
						filter = []string{a}
						label += "@" + a
					}
					n, err = routelib.Domains(&site, filter, &cond)
				}
				if err != nil {
					return err
				}
				if n == 0 {
					continue
				}
				if strings.ContainsAny(label, "/\\") || label == "." || label == ".." {
					return fmt.Errorf("invalid archive label %q", label)
				}
				w, err := z.CreateHeader(&zip.FileHeader{Name: kind + "/" + label + ".srs", Method: zip.Store})
				if err != nil {
					return err
				}
				head := option.DefaultHeadlessRule{Domain: cond.Full, DomainSuffix: cond.Suffix, DomainKeyword: cond.Keyword, DomainRegex: cond.Regex, IPCIDR: cond.CIDR}
				err = srs.Write(w, option.PlainRuleSet{Rules: []option.HeadlessRule{{Type: C.RuleTypeDefault, DefaultOptions: head}}}, C.RuleSetVersionCurrent)
				if err != nil {
					return fmt.Errorf("%s:%s: %w", kind, label, err)
				}
				m.Tags[kind] = append(m.Tags[kind], label)
			}
		}
		sort.Strings(m.Tags[kind])
	}
	if err = z.Close(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	archive, err := os.ReadFile(filepath.Join(stage, "sing-box.zip"))
	if err != nil {
		return err
	}
	m.Files["singbox"] = routelib.File{Path: "sing-box.zip", SHA256: fmt.Sprintf("%x", sha256.Sum256(archive))}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(stage, "manifest.json"), data, 0644); err != nil {
		return err
	}
	if err = os.Rename(stage, out); err != nil {
		return err
	}
	fmt.Printf("%s %x geosite=%d geoip=%d\n", version, sha256.Sum256(data), len(m.Tags["geosite"]), len(m.Tags["geoip"]))
	return nil
}
