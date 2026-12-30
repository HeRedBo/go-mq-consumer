package retry

import (
	"testing"
	"time"
)

func fixedJitter(v float64) func() float64 {
	return func() float64 { return v }
}

func TestDefaultPolicy(t *testing.T) {
	p := DefaultPolicy()
	if p.MaxRetries != 2 || p.MaxAttempts() != 3 {
		t.Errorf("default MaxRetries = %d, MaxAttempts = %d, want 2 / 3", p.MaxRetries, p.MaxAttempts())
	}
	if p.BaseDelay != 100*time.Millisecond || p.MaxDelay != 500*time.Millisecond {
		t.Errorf("default delays = %s / %s, want 100ms / 500ms", p.BaseDelay, p.MaxDelay)
	}
}

func TestPolicyMaxAttempts(t *testing.T) {
	tests := []struct {
		maxRetries int
		want       int
	}{
		{maxRetries: -1, want: 1},
		{maxRetries: 0, want: 1},
		{maxRetries: 2, want: 3},
		{maxRetries: 5, want: 6},
	}
	for _, tt := range tests {
		p := NewPolicy(tt.maxRetries, time.Millisecond, time.Second, fixedJitter(0))
		if got := p.MaxAttempts(); got != tt.want {
			t.Errorf("MaxAttempts(maxRetries=%d) = %d, want %d", tt.maxRetries, got, tt.want)
		}
	}
}

func TestPolicyDelayJitterBounds(t *testing.T) {
	const (
		base = 100 * time.Millisecond
		max  = 500 * time.Millisecond
	)

	tests := []struct {
		name    string
		attempt int
		jitter  float64
		want    time.Duration
	}{
		{name: "attempt 1 no jitter", attempt: 1, jitter: 0, want: 50 * time.Millisecond},
		{name: "attempt 1 mid jitter", attempt: 1, jitter: 0.5, want: 75 * time.Millisecond},
		{name: "attempt 1 full jitter", attempt: 1, jitter: 1, want: 100 * time.Millisecond},
		{name: "attempt 2 no jitter", attempt: 2, jitter: 0, want: 100 * time.Millisecond},
		{name: "attempt 2 mid jitter", attempt: 2, jitter: 0.5, want: 150 * time.Millisecond},
		{name: "attempt 2 full jitter", attempt: 2, jitter: 1, want: 200 * time.Millisecond},
		{name: "attempt 0 clamps to first", attempt: 0, jitter: 1, want: 100 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewPolicy(2, base, max, fixedJitter(tt.jitter))
			if got := p.Delay(tt.attempt); got != tt.want {
				t.Errorf("Delay(%d) with jitter %.2f = %s, want %s", tt.attempt, tt.jitter, got, tt.want)
			}
		})
	}
}

func TestPolicyDelayCappedAtMax(t *testing.T) {
	const (
		base = 400 * time.Millisecond
		max  = 500 * time.Millisecond
	)

	noJitter := NewPolicy(5, base, max, fixedJitter(0))
	if got := noJitter.Delay(2); got != 250*time.Millisecond {
		t.Errorf("Delay(2) capped with jitter=0 = %s, want 250ms", got)
	}
	fullJitter := NewPolicy(5, base, max, fixedJitter(1))
	for _, attempt := range []int{1, 2, 3, 10} {
		got := fullJitter.Delay(attempt)
		if got > max {
			t.Errorf("Delay(%d) = %s, must not exceed max %s", attempt, got, max)
		}
		if got <= 0 {
			t.Errorf("Delay(%d) = %s, must be > 0", attempt, got)
		}
	}
	if got := fullJitter.Delay(2); got != max {
		t.Errorf("Delay(2) capped with jitter=1 = %s, want %s", got, max)
	}
}

func TestPolicyDelayDefaultRandomWithinBounds(t *testing.T) {
	p := DefaultPolicy()
	for attempt := 1; attempt <= 6; attempt++ {
		got := p.Delay(attempt)
		if got <= 0 || got > DefaultMaxDelay {
			t.Errorf("Delay(%d) = %s, want in (0, %s]", attempt, got, DefaultMaxDelay)
		}
	}
	// attempt 1 指数退避基数为 100ms，抖动后应落在 [50ms, 100ms]。
	for i := 0; i < 50; i++ {
		got := p.Delay(1)
		if got < 50*time.Millisecond || got > 100*time.Millisecond {
			t.Errorf("Delay(1) = %s, want in [50ms, 100ms]", got)
		}
	}
}

func TestPolicyDelayHandlesInvalidJitterAndZeroDelay(t *testing.T) {
	p := NewPolicy(2, 10*time.Millisecond, 20*time.Millisecond, func() float64 { return 2 })
	if got := p.Delay(1); got != 10*time.Millisecond {
		t.Errorf("Delay(1) with out-of-range jitter = %s, want 10ms", got)
	}

	zero := Policy{MaxRetries: 2}
	if got := zero.Delay(1); got <= 0 || got > DefaultMaxDelay {
		t.Errorf("zero-value policy Delay(1) = %s, want default bounds", got)
	}
}
