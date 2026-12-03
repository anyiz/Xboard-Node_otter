package routelib

import (
	"fmt"
	"net/netip"
	"strings"

	"github.com/cedar2025/xboard-node/internal/model"
	r "github.com/xtls/xray-core/app/router"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

type File struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type Manifest struct {
	Attributes map[string][]string `json:"attributes,omitempty"`
	Version    string              `json:"version"`
	Files      map[string]File     `json:"files"`
	Tags       map[string][]string `json:"tags"`
}

// Index keeps slices into the raw protobuf so only requested countries need
// fully decoded domain and CIDR objects at runtime.
func Index(data []byte) (map[string][]byte, error) {
	out := map[string][]byte{}
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 || num != 1 || typ != protowire.BytesType {
			return nil, fmt.Errorf("invalid DAT entry")
		}
		entry, m := protowire.ConsumeBytes(data[n:])
		if m < 0 {
			return nil, protowire.ParseError(m)
		}
		data = data[n+m:]
		var name string
		for fields := entry; len(fields) > 0; {
			f, t, k := protowire.ConsumeTag(fields)
			if k < 0 {
				return nil, protowire.ParseError(k)
			}
			fields = fields[k:]
			if f == 1 && t == protowire.BytesType {
				v, size := protowire.ConsumeString(fields)
				if size < 0 {
					return nil, protowire.ParseError(size)
				}
				name = strings.ToLower(v)
				break
			}
			k = protowire.ConsumeFieldValue(f, t, fields)
			if k < 0 {
				return nil, protowire.ParseError(k)
			}
			fields = fields[k:]
		}
		if name == "" || out[name] != nil {
			return nil, fmt.Errorf("empty or duplicate DAT tag %q", name)
		}
		out[name] = entry
	}
	return out, nil
}

func Domains(site *r.GeoSite, attrs []string, out *model.LibraryMatch) (int, error) {
	count := 0
next:
	for _, d := range site.Domain {
		for _, want := range attrs {
			found := false
			for _, a := range d.Attribute {
				if strings.EqualFold(a.Key, want) {
					found = true
					break
				}
			}
			if !found {
				continue next
			}
		}
		switch d.Type {
		case r.Domain_Full:
			out.Full = append(out.Full, d.Value)
		case r.Domain_Domain:
			out.Suffix = append(out.Suffix, d.Value)
		case r.Domain_Plain:
			out.Keyword = append(out.Keyword, d.Value)
		case r.Domain_Regex:
			out.Regex = append(out.Regex, d.Value)
		default:
			return 0, fmt.Errorf("unknown domain type %d", d.Type)
		}
		count++
	}
	return count, nil
}

func Prefixes(entry []byte, out *model.LibraryMatch) (int, error) {
	var ips r.GeoIP
	if err := proto.Unmarshal(entry, &ips); err != nil {
		return 0, err
	}
	if ips.ReverseMatch {
		return 0, fmt.Errorf("unsupported reversed DAT entry %s", ips.CountryCode)
	}
	for _, c := range ips.Cidr {
		ip, ok := netip.AddrFromSlice(c.Ip)
		if !ok || c.Prefix > uint32(ip.BitLen()) {
			return 0, fmt.Errorf("invalid prefix in %s", ips.CountryCode)
		}
		out.CIDR = append(out.CIDR, netip.PrefixFrom(ip, int(c.Prefix)).Masked().String())
	}
	return len(ips.Cidr), nil
}
