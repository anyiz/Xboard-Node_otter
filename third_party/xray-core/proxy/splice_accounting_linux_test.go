package proxy_test

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func tcpPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client, err := net.DialTCP("tcp4", nil, ln.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	server, err := ln.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	for _, conn := range []*net.TCPConn{client, server} {
		if err := conn.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	return client, server
}

func TestSpliceCountersBeforeClose(t *testing.T) {
	source, from := tcpPair(t)
	to, sink := tcpPair(t)
	ctx := session.ContextWithInbound(t.Context(), &session.Inbound{CanSpliceCopy: 1})
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{CanSpliceCopy: 1}})
	timer := signal.CancelAfterInactivity(ctx, func() {}, time.Minute)
	defer timer.SetTimeout(0)
	var read, written, user stats.Counter
	done := make(chan error, 1)
	go func() {
		done <- proxy.CopyRawConnIfExist(ctx, &stat.CounterConnection{Connection: from, ReadCounter: &read},
			&stat.CounterConnection{Connection: to, WriteCounter: &written}, &dispatcher.SizeStatWriter{Counter: &user}, timer, nil)
	}()
	payload := bytes.Repeat([]byte("abcd"), (2<<20)/4+7)
	sent := make(chan error, 1)
	go func() { _, err := source.Write(payload); sent <- err }()
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(sink, got); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("transfer failed: %v", err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	for _, c := range []*stats.Counter{&user, &read, &written} {
		if n := c.Value(); n != 2<<20 {
			t.Fatalf("active counter = %d, want 2 MiB", n)
		}
	}
	if err := source.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, c := range []*stats.Counter{&user, &read, &written} {
		if n := c.Value(); n != int64(len(got)) {
			t.Fatalf("final counter = %d, want %d", n, len(got))
		}
	}
}
