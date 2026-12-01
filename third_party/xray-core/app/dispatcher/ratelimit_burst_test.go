package dispatcher

import (
	"bytes"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"golang.org/x/time/rate"
)

func TestRateLimitWriterSplitsLargeBatch(t *testing.T) {
	var output bytes.Buffer
	writer := RateLimitWriter{Writer: buf.NewWriter(&output), Limiter: rate.NewLimiter(1e7, 7), Context: t.Context()}
	want := []byte("first-second-and-third")
	var input buf.MultiBuffer
	for _, s := range []string{"first-", "second-and-", "third"} {
		b := buf.New()
		b.Write([]byte(s))
		input = append(input, b)
	}
	if err := writer.WriteMultiBuffer(input); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(output.Bytes(), want) {
		t.Fatalf("output = %q", output.Bytes())
	}
}
