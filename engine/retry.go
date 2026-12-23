package engine

import (
	"math"
	"time"
)

type RetryPolicy struct {
	MaxAttempts int

	InitialInterval time.Duration

	BackoffCoefficient float64

	MaxInterval time.Duration
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxAttempts: 1}
}

func (p RetryPolicy) Backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := p.InitialInterval
	if base <= 0 {
		base = time.Second
	}
	coeff := p.BackoffCoefficient
	if coeff <= 0 {
		coeff = 2.0
	}
	mult := math.Pow(coeff, float64(attempt-1))
	limit := p.MaxInterval
	if limit <= 0 {
		limit = math.MaxInt64
	}
	d := float64(base) * mult
	if d >= float64(limit) {
		return limit
	}
	return time.Duration(d)
}

type StepOptions struct {
	Retry   RetryPolicy
	Timeout time.Duration

	AtMostOnce bool
}
