package breaker_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Pratanu123/notification-engine/internal/breaker"
)

func TestStartsClosedAndAllows(t *testing.T) {
	b := breaker.New("v", breaker.Config{FailureThreshold: 3, Cooldown: time.Minute})
	assert.Equal(t, breaker.Closed, b.State())
	assert.True(t, b.Allow())
}

func TestTripsOpenAfterNFailures(t *testing.T) {
	b := breaker.New("v", breaker.Config{FailureThreshold: 3, Cooldown: time.Minute})
	for i := 0; i < 2; i++ {
		require.True(t, b.Allow())
		b.RecordFailure()
		assert.Equal(t, breaker.Closed, b.State())
	}
	require.True(t, b.Allow())
	b.RecordFailure()
	assert.Equal(t, breaker.Open, b.State())
	assert.False(t, b.Allow(), "open breaker must reject before cooldown")
}

func TestOpenRejectsWithoutCallingWrappedFunction(t *testing.T) {
	clock := breaker.NewFakeClock(time.Now())
	b := breaker.NewWithClock("v", breaker.Config{FailureThreshold: 1, Cooldown: time.Minute}, clock)

	require.Error(t, b.Execute(func() error { return errors.New("fail") }))
	assert.Equal(t, breaker.Open, b.State())

	var calls atomic.Int32
	err := b.Execute(func() error {
		calls.Add(1)
		return nil
	})
	assert.ErrorIs(t, err, breaker.ErrOpen)
	assert.Equal(t, int32(0), calls.Load(), "wrapped function must not run while Open")
}

func TestHalfOpenAllowsExactlyOneTrialAfterCooldown(t *testing.T) {
	clock := breaker.NewFakeClock(time.Unix(0, 0))
	b := breaker.NewWithClock("v", breaker.Config{FailureThreshold: 1, Cooldown: 30 * time.Second}, clock)

	require.Error(t, b.Execute(func() error { return errors.New("boom") }))
	assert.Equal(t, breaker.Open, b.State())
	assert.False(t, b.Allow())

	clock.Advance(29 * time.Second)
	assert.False(t, b.Allow(), "still within cooldown")

	clock.Advance(2 * time.Second)
	assert.True(t, b.Allow(), "cooldown elapsed → Half-Open trial")
	assert.Equal(t, breaker.HalfOpen, b.State())
	assert.False(t, b.Allow(), "second trial must be blocked")
}

func TestHalfOpenSuccessClosesAndResetsFailures(t *testing.T) {
	clock := breaker.NewFakeClock(time.Unix(0, 0))
	b := breaker.NewWithClock("v", breaker.Config{FailureThreshold: 1, Cooldown: time.Second}, clock)

	_ = b.Execute(func() error { return errors.New("x") })
	clock.Advance(2 * time.Second)

	err := b.Execute(func() error { return nil })
	require.NoError(t, err)
	assert.Equal(t, breaker.Closed, b.State())
	assert.Equal(t, int32(0), b.Failures())
	assert.True(t, b.Allow())
}

func TestHalfOpenFailureReopensAndRestartsCooldown(t *testing.T) {
	clock := breaker.NewFakeClock(time.Unix(0, 0))
	b := breaker.NewWithClock("v", breaker.Config{FailureThreshold: 1, Cooldown: 10 * time.Second}, clock)

	_ = b.Execute(func() error { return errors.New("x") })
	clock.Advance(11 * time.Second)

	err := b.Execute(func() error { return errors.New("still bad") })
	assert.Error(t, err)
	assert.Equal(t, breaker.Open, b.State())

	// Cooldown restarted at failure time — still closed to traffic.
	clock.Advance(5 * time.Second)
	assert.False(t, b.Allow())

	clock.Advance(6 * time.Second)
	assert.True(t, b.Allow())
	assert.Equal(t, breaker.HalfOpen, b.State())
}

func TestConcurrentAccessRaceFree(t *testing.T) {
	clock := breaker.NewFakeClock(time.Now())
	b := breaker.NewWithClock("v", breaker.Config{FailureThreshold: 5, Cooldown: 50 * time.Millisecond}, clock)

	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = b.Execute(func() error {
					if (i+j)%7 == 0 {
						return errors.New("fail")
					}
					return nil
				})
				if j%20 == 0 {
					clock.Advance(time.Millisecond)
				}
				_ = b.State()
				_ = b.Allow()
			}
		}(i)
	}
	wg.Wait()
}

func TestConcurrentHalfOpenOnlyOneTrial(t *testing.T) {
	clock := breaker.NewFakeClock(time.Unix(0, 0))
	b := breaker.NewWithClock("v", breaker.Config{FailureThreshold: 1, Cooldown: time.Second}, clock)
	_ = b.Execute(func() error { return errors.New("x") })
	clock.Advance(2 * time.Second)

	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.Allow() {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	assert.Equal(t, int32(1), allowed.Load())
}
