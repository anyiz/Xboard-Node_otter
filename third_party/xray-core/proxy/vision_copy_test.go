package proxy

import (
	"bytes"
	"io"
	"net"
	"slices"
	"testing"
	"time"
)

func TestDirectTCPCopyChangesMethodAtAccountedBoundary(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	dst, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	sink, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	deadline := time.Now().Add(5 * time.Second)
	dst.SetDeadline(deadline)
	sink.SetDeadline(deadline)

	payload := bytes.Repeat([]byte("abc"), (2<<20)/3+10)
	type result struct {
		data []byte
		err  error
	}
	received := make(chan result, 1)
	go func() {
		b, err := io.ReadAll(sink)
		received <- result{b, err}
	}()
	var counts []int64
	c := directTCPCopy{dst: dst, src: io.LimitedReader{R: bytes.NewReader(payload)}, account: func(n int64) {
		counts = append(counts, n)
	}}
	if err := c.transfer(1, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.transfer(0, make([]byte, 65536)); err != io.EOF {
		t.Fatalf("end of copy: %v", err)
	}
	if err := dst.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got := <-received
	if got.err != nil || !bytes.Equal(got.data, payload) {
		t.Fatalf("received %d bytes: %v", len(got.data), got.err)
	}
	if !slices.Equal(counts, []int64{1 << 20, 1 << 20, int64(len(payload)) - (2 << 20)}) {
		t.Fatalf("counts = %v", counts)
	}
}
