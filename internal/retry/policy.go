package retry

import (
	"math/rand"
	"time"
)

const (
	// DefaultMaxRetries 是瞬时错误的最大重试次数（总尝试次数 = 1 + MaxRetries = 3）。
	DefaultMaxRetries = 2
	// DefaultBaseDelay 是首次重试的退避基数。
	DefaultBaseDelay = 100 * time.Millisecond
	// DefaultMaxDelay 是单次退避的上限。
	DefaultMaxDelay = 500 * time.Millisecond
)

// Policy 描述重试次数与退避策略。
type Policy struct {
	// MaxRetries 是初次尝试之后允许的最大重试次数。
	MaxRetries int
	// BaseDelay 是第一次退避的基数，之后按 2 倍指数增长。
	BaseDelay time.Duration
	// MaxDelay 是退避上限（含抖动后的最终值也不超过该上限）。
	MaxDelay time.Duration
	// jitter 返回 [0,1] 的随机数；为 nil 时使用 math/rand（可注入用于单测）。
	jitter func() float64
}

// DefaultPolicy 返回默认策略：最多重试 2 次，基退避 100ms，上限 500ms，带随机抖动。
func DefaultPolicy() Policy {
	return Policy{
		MaxRetries: DefaultMaxRetries,
		BaseDelay:  DefaultBaseDelay,
		MaxDelay:   DefaultMaxDelay,
	}
}

// NewPolicy 创建自定义策略；jitter 为 nil 时使用默认随机源。
func NewPolicy(maxRetries int, baseDelay, maxDelay time.Duration, jitter func() float64) Policy {
	return Policy{
		MaxRetries: maxRetries,
		BaseDelay:  baseDelay,
		MaxDelay:   maxDelay,
		jitter:     jitter,
	}
}

// MaxAttempts 返回总尝试次数（初次尝试 + 重试次数）。
func (p Policy) MaxAttempts() int {
	if p.MaxRetries < 0 {
		return 1
	}
	return p.MaxRetries + 1
}

// Delay 返回第 attempt 次失败后（attempt 从 1 开始）的退避等待时间。
// 先按指数退避计算并截断到 MaxDelay，再在 [delay/2, delay] 区间内应用随机抖动，
// 因此最终结果始终大于 0 且不超过 MaxDelay。
func (p Policy) Delay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}

	base := p.BaseDelay
	if base <= 0 {
		base = DefaultBaseDelay
	}
	maxDelay := p.MaxDelay
	if maxDelay <= 0 {
		maxDelay = DefaultMaxDelay
	}
	if maxDelay < base {
		maxDelay = base
	}

	delay := base
	for i := 1; i < attempt; i++ {
		if delay >= maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}
	if delay > maxDelay {
		delay = maxDelay
	}

	rnd := p.jitter
	if rnd == nil {
		rnd = rand.Float64
	}
	ratio := rnd()
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}

	half := delay / 2
	return half + time.Duration(ratio*float64(delay-half))
}
