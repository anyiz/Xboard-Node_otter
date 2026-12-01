package proxy

import (
	"io"
	"net"
	"runtime"
	"time"

	"github.com/xtls/xray-core/common/bytespool"
)

type directTCPCopy struct {
	dst     *net.TCPConn
	src     io.LimitedReader
	account func(int64)
}

// A zero chunk count runs through EOF. Both methods publish the same MiB
// increments while the stream is live, including the final partial write.
func (c *directTCPCopy) transfer(chunks int, scratch []byte) error {
	plainWriter := struct{ io.Writer }{c.dst}
	for i := 0; chunks == 0 || i < chunks; i++ {
		c.src.N = 1 << 20
		var n int64
		var err error
		if scratch == nil {
			n, err = c.dst.ReadFrom(&c.src)
		} else {
			// Hide ReadFrom so the kernel can assemble fresh TCP segments from
			// contiguous data. Read forwards available bytes without filling scratch.
			n, err = io.CopyBuffer(plainWriter, &c.src, scratch)
		}
		c.account(n)
		if err != nil {
			return err
		}
		if c.src.N != 0 {
			return io.EOF
		}
	}
	return nil
}

func copyDirectTCP(dst *net.TCPConn, src net.Conn, account func(int64)) error {
	c := directTCPCopy{dst: dst, src: io.LimitedReader{R: src}, account: account}
	if _, ok := src.(*net.TCPConn); !ok || runtime.GOOS != "linux" {
		return c.transfer(0, nil)
	}
	// Stay on splice for short transfers and slower paths. Only compare copy
	// methods on an established bulk stream already exceeding about 2 Gbit/s.
	start := time.Now()
	if err := c.transfer(8, nil); err != nil {
		return err
	}
	if time.Since(start) > 32*time.Millisecond {
		return c.transfer(0, nil)
	}

	scratch := bytespool.Alloc(32 << 10)
	var spliceTime, bufferedTime time.Duration
	var wins int
	// Alternate which method goes first to reduce TCP warm-up bias. Trials
	// forward live bytes in order. No read-ahead, extra traffic or socket tuning.
	for pair := 0; pair < 3; pair++ {
		var splice, buffered time.Duration
		for trial := 0; trial < 2; trial++ {
			useBuffer := (pair+trial)%2 != 0
			var buf []byte
			if useBuffer {
				buf = scratch
			}
			start = time.Now()
			if err := c.transfer(16, buf); err != nil {
				bytespool.Free(scratch)
				return err
			}
			if useBuffer {
				buffered = time.Since(start)
			} else {
				splice = time.Since(start)
			}
		}
		spliceTime += splice
		bufferedTime += buffered
		if buffered < splice {
			wins++
		}
	}
	// Prefer splice unless buffered writes are repeatedly and materially faster.
	if wins >= 2 && bufferedTime < spliceTime-spliceTime/10 {
		defer bytespool.Free(scratch)
		return c.transfer(0, scratch)
	}
	bytespool.Free(scratch)
	return c.transfer(0, nil)
}
