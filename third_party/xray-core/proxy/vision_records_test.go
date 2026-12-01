package proxy

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/session"
)

func testTLSRecord(kind byte, body []byte) []byte {
	header := []byte{kind, 3, 3, 0, 0}
	binary.BigEndian.PutUint16(header[3:], uint16(len(body)))
	return append(header, body...)
}

func TestVisionDownlinkRecordBoundary(t *testing.T) {
	// An apparent header inside ciphertext must never change the split point.
	record := testTLSRecord(23, bytes.Repeat([]byte{23, 3, 3, 0, 1, 42}, 1500))
	next := testTLSRecord(23, []byte("next record"))
	for cut := 1; cut < len(record); cut++ {
		var cursor tlsRecordCursor
		if cursor.advance(record[:cut], true) != 0 {
			t.Fatalf("direct before end of record at %d", cut)
		}
		if got := cursor.advance(record[cut:], true); got != len(record)-cut {
			t.Fatalf("split at %d: got %d", cut, got)
		}
	}
	for _, prefix := range [][]byte{{23, 3, 3, 255, 255}, {23, 3, 3, 0, 0}, {42, 3, 3, 0, 1}} {
		var cursor tlsRecordCursor
		if cursor.advance(append(prefix, next...), true) != 0 || !cursor.invalid {
			t.Fatal("invalid record resynchronized on payload")
		}
	}
}

func TestVisionWritesDirectCommandBeforeRawSuffix(t *testing.T) {
	raw, peer := net.Pipe()
	defer raw.Close()
	defer peer.Close()
	raw.SetDeadline(time.Now().Add(5 * time.Second))
	var padded bytes.Buffer
	uuid := bytes.Repeat([]byte{0x42}, 16)
	state := NewTrafficState(uuid)
	state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, true
	state.NumberOfPacketToFilter = 0
	in := &session.Inbound{CanSpliceCopy: 2}
	w := NewVisionWriter(buf.NewWriter(&padded), state, false, session.ContextWithInbound(t.Context(), in), raw, nil, nil)
	record := testTLSRecord(23, bytes.Repeat([]byte{1, 2, 3}, 4000))
	suffix := testTLSRecord(23, []byte("raw suffix"))
	gotRaw := make(chan []byte, 1)
	go func() {
		data := make([]byte, len(suffix))
		n, _ := io.ReadFull(peer, data)
		gotRaw <- data[:n]
	}()
	for _, part := range [][]byte{record[:2], record[2:17], append(bytes.Clone(record[17:]), suffix...)} {
		if err := w.WriteMultiBuffer(buf.MergeBytes(nil, part)); err != nil {
			t.Fatal(err)
		}
	}
	raw.Close()
	if data := <-gotRaw; !bytes.Equal(data, suffix) || in.CanSpliceCopy != 1 {
		t.Fatalf("raw bytes %d, splice state %d", len(data), in.CanSpliceCopy)
	}
	if !bytes.HasPrefix(padded.Bytes(), uuid) {
		t.Fatal("missing Vision UUID")
	}
	frames := padded.Bytes()[len(uuid):]
	var decoded []byte
	for len(frames) != 0 {
		if len(frames) < 5 {
			t.Fatal("truncated padding header")
		}
		cmd := frames[0]
		body, pad := int(binary.BigEndian.Uint16(frames[1:3])), int(binary.BigEndian.Uint16(frames[3:5]))
		if 5+body+pad > len(frames) {
			t.Fatal("truncated padding body")
		}
		decoded = append(decoded, frames[5:5+body]...)
		frames = frames[5+body+pad:]
		if (len(frames) == 0 && cmd != CommandPaddingDirect) || (len(frames) != 0 && cmd != CommandPaddingContinue) {
			t.Fatalf("unexpected padding command %d", cmd)
		}
	}
	if !bytes.Equal(decoded, record) {
		t.Fatalf("padded payload %d, want %d", len(decoded), len(record))
	}
}
