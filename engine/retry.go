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
	d := time.Duration(float64(base) * mult)
	if p.MaxInterval > 0 && d > p.MaxInterval {
		return p.MaxInterval
	}
	return d
}

type StepOptions struct {
	Retry   RetryPolicy
	Timeout time.Duration
}
