package storage

import "time"

// Clock provides the current time for storage and engine operations.
// All components must use an injected Clock instead of calling time.Now()
// directly so virtual-clock testing and clock-skew simulation work deterministically.
type Clock interface {
	Now() time.Time
}

// RealClock uses the system wall clock in UTC.
type RealClock struct{}

// Now returns the current UTC time.
func (RealClock) Now() time.Time {
	return time.Now().UTC()
}
