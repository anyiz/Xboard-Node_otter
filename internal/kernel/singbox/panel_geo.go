package singbox

import (
	"bytes"
	_ "embed"
	"fmt"
	"strings"
	"sync"

	"github.com/cedar2025/xboard-node/internal/model"
	"github.com/sagernet/sing-box/common/srs"
	"github.com/sagernet/sing-box/option"
)

const (
	siteCN = "otter-panel-geosite-cn"
	ipCN   = "otter-panel-geoip-cn"
)

// Source: https://raw.githubusercontent.com/SagerNet/sing-geosite/rule-set/geosite-cn.srs
//
//go:embed rules/geosite-cn.srs
var siteData []byte

// Source: https://raw.githubusercontent.com/SagerNet/sing-geoip/rule-set/geoip-cn.srs
//
//go:embed rules/geoip-cn.srs
var ipData []byte

// Share the immutable binary matchers. Each router owns its rule-set lifecycle.
var panelSets = map[string]func() (option.PlainRuleSet, error){
	siteCN: embeddedSet(siteData),
	ipCN:   embeddedSet(ipData),
}

func embeddedSet(data []byte) func() (option.PlainRuleSet, error) {
	return sync.OnceValues(func() (option.PlainRuleSet, error) {
		set, err := srs.Read(bytes.NewReader(data), false)
		if err != nil {
			return option.PlainRuleSet{}, err
		}
		return set.Upgrade()
	})
}

func panelGeoTag(action, match string) string {
	if action != "block" && action != "" {
		return ""
	}
	switch strings.ToLower(strings.TrimSpace(match)) {
	case "geosite:cn":
		return siteCN
	case "geoip:cn":
		return ipCN
	}
	return ""
}

func addPanelSets(route *option.RouteOptions, routes []model.RouteRule) error {
	added := make(map[string]bool)
	for _, rule := range routes {
		if rule.Shared != nil {
			continue
		}
		for _, match := range rule.Match {
			tag := panelGeoTag(rule.Action, match)
			if tag == "" || added[tag] {
				continue
			}
			for _, existing := range route.RuleSet {
				if existing.Tag == tag {
					return fmt.Errorf("panel rule-set tag conflicts with custom set: %s", tag)
				}
			}
			set, err := panelSets[tag]()
			if err != nil {
				return fmt.Errorf("decode %s: %w", tag, err)
			}
			route.RuleSet = append(route.RuleSet, option.RuleSet{Type: "inline", Tag: tag, InlineOptions: set})
			added[tag] = true
		}
	}
	return nil
}
