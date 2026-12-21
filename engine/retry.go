package engine

import (
	"math"
	"time"
)

// RetryPolicy configures per-step retry attempts and exponential backoff.
type RetryPolicy struct {
	// MaxAttempts is the total number of attempts (including the initial attempt).
	// Values <= 1 mean no retries.
	MaxAttempts int

	// InitialInterval is the backoff duration after attempt 1 fails.
	InitialInterval time.Duration

	// BackoffCoefficient multiplies the backoff on each subsequent attempt (default 2.0).
	BackoffCoefficient float64

	// MaxInterval caps the computed backoff duration (0 means uncapped).
	MaxInterval time.Duration
}

// DefaultRetryPolicy returns a single-attempt policy (no retries).
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxAttempts: 1}
}

// Backoff computes the deterministic backoff duration after the given 1-based attempt fails.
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

// StepOptions configures an individual Step execution.
type StepOptions struct {
	Retry   RetryPolicy
	Timeout time.Duration
}
