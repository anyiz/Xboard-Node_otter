package freedom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/net"
)

func TestRetryTCPDial(t *testing.T) {
	refused := errors.New("refused")
	for _, succeedAt := range []int{1, 5, 6} {
		calls := 0
		var retry tcpDialRetry
		err := retry.run(t.Context(), func(context.Context) error {
			calls++
			if calls == succeedAt {
				return nil
			}
			return refused
		})
		if calls != min(succeedAt, 5) || (succeedAt <= 5 && err != nil) || (succeedAt > 5 && err != refused) {
			t.Fatalf("success at %d: calls=%d err=%v", succeedAt, calls, err)
		}
	}
}

func TestRetryTCPDialCancelDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	var retry tcpDialRetry
	err := retry.run(ctx, func(context.Context) error {
		calls++
		if calls == 2 {
			time.AfterFunc(5*time.Millisecond, cancel)
		}
		return errors.New("unreachable")
	})
	if calls != 2 || !errors.Is(err, context.Canceled) {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestTCPAlternateIPs(t *testing.T) {
	v4 := net.ParseIP("192.0.2.1")
	v6 := net.ParseIP("2001:db8::1")
	other := net.ParseIP("192.0.2.2")
	ips := []net.IP{v6, other, v4, v4.To4(), v6}
	original := slices.Clone(ips)
	got := alternateIPs(ips, 2)
	want := []net.Address{net.IPAddress(v6), net.IPAddress(other)}
	if !slices.Equal(got, want) || !slices.EqualFunc(ips, original, net.IP.Equal) {
		t.Fatalf("alternates=%v input=%v", got, ips)
	}
	if got := alternateIPs([]net.IP{v4, v4.To4()}, 0); len(got) != 0 {
		t.Fatalf("duplicate address returned as alternate: %v", got)
	}
}

func TestTCPRetryBackoffWithAlternates(t *testing.T) {
	for _, tc := range []struct {
		name           string
		err            error
		withAlternates bool
		want           time.Duration
	}{
		{"refused with alternatives", fmt.Errorf("dial: %w", syscall.ECONNREFUSED), true, 0},
		{"refused after exhaustion", syscall.ECONNREFUSED, false, 600 * time.Millisecond},
		{"other failure with alternatives", errors.New("other"), true, 600 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var retry tcpDialRetry
				start := time.Now()
				attempts := 0
				err := retry.run(t.Context(), func(context.Context) error {
					attempts++
					if tc.withAlternates && attempts == 1 {
						retry.alternates = make([]net.Address, maxTCPDialAttempts-1)
					} else if len(retry.alternates) > 0 {
						retry.alternates = retry.alternates[1:]
					}
					return tc.err
				})
				if elapsed := time.Since(start); err != tc.err || attempts != maxTCPDialAttempts || elapsed != tc.want {
					t.Fatalf("attempts=%d err=%v elapsed=%v, want %v", attempts, err, elapsed, tc.want)
				}
			})
		})
	}
}
