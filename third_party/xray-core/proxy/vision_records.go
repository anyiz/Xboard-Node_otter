package proxy

import (
	"encoding/binary"

	"github.com/xtls/xray-core/common/buf"
)

// Track the downlink from its first byte. TCP reads may split a TLS header
// or body, or contain the end of one record and the start of the next.
type tlsRecordCursor struct {
	header    [5]byte
	filled    int
	remaining int
	invalid   bool
}

// advance returns the byte offset just past the first eligible record.
// Never look for a header inside a record body or resynchronize on ciphertext.
func (c *tlsRecordCursor) advance(data []byte, allowDirect bool) int {
	for offset := 0; !c.invalid && offset < len(data); {
		if c.filled < len(c.header) {
			n := copy(c.header[c.filled:], data[offset:])
			c.filled += n
			offset += n
			if c.filled < len(c.header) {
				break
			}
			c.remaining = int(binary.BigEndian.Uint16(c.header[3:]))
			if c.header[0] < 20 || c.header[0] > 23 || c.header[1] != 3 || c.header[2] > 3 || c.remaining == 0 || c.remaining > (1<<14)+2048 {
				c.invalid = true
				break
			}
		}
		n := min(c.remaining, len(data)-offset)
		c.remaining -= n
		offset += n
		if c.remaining == 0 {
			c.filled = 0
			if allowDirect && c.header[0] == 23 && c.header[2] == 3 {
				return offset
			}
		}
	}
	return 0
}

// Split the padded prefix from the raw suffix without delaying either write.
func (c *tlsRecordCursor) split(mb buf.MultiBuffer, allowDirect bool) (prefix, suffix buf.MultiBuffer, direct bool) {
	for i, b := range mb {
		end := c.advance(b.Bytes(), allowDirect)
		if end == 0 {
			continue
		}
		if int32(end) == b.Len() {
			return mb[: i+1 : i+1], mb[i+1:], true
		}
		last := buf.New()
		last.Write(b.BytesTo(int32(end)))
		b.Advance(int32(end))
		return append(mb[:i:i], last), mb[i:], true
	}
	return mb, nil, false
}
