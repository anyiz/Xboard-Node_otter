package xray

import (
	"context"
	"net/netip"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/pipe"
)

func TestConnectionDispatcherTracksSocketAndClaimSeparately(t *testing.T) {
	d := &connectionDispatcher{}
	email := userEmail(1)
	d.setUserIDs(map[string]int{email: 1})
	target := net.TCPDestination(net.ParseAddress("127.0.0.1"), 443)
	ctx := session.ContextWithInbound(context.Background(), &session.Inbound{
		User:   &protocol.MemoryUser{Email: email},
		Source: net.TCPDestination(net.ParseAddress("192.0.2.20"), 5000),
	})
	ctx = internet.ContextWithOptionalProxySource(ctx, netip.MustParseAddr("198.51.100.20"))
	reader, _ := pipe.New()
	link := &transport.Link{Reader: reader, Writer: buf.Discard}
	finish := d.trackLink(ctx, link, target)
	if link.Reader != reader {
		t.Fatal("tracking must preserve the original pipe reader")
	}
	alive, count := d.GetConnectionState()
	if count != 1 || !alive[1]["192.0.2.20"] || alive[1]["198.51.100.20"] {
		t.Fatalf("unexpected socket snapshot: %v, count=%d", alive, count)
	}
	if got := d.proxySources.Snapshot()[1]; len(got) != 1 || got[0] != "198.51.100.20" {
		t.Fatalf("unexpected source claims: %v", got)
	}
	link.Writer.(*closeTrackingWriter).Close()
	finish()
	alive, count = d.GetConnectionState()
	if count != 0 || len(alive) != 0 || len(d.proxySources.Snapshot()) != 0 {
		t.Fatalf("closing a connection left stale tracking: %v, count=%d", alive, count)
	}
}
