package breaker_test

import (
	"sync"
	"testing"
	"time"

	"github.com/Pratanu123/notification-engine/internal/breaker"
)

func TestTripsOpenAfterThreshold(t *testing.T) {
	b := breaker.New("v", breaker.Config{FailureThreshold: 3, Cooldown: time.Minute})
	for i := 0; i < 2; i++ {
		if !b.Allow() {
			t.Fatal("should allow while closed")
		}
		b.RecordFailure()
		if b.State() != breaker.Closed {
			t.Fatalf("still closed after %d failures", i+1)
		}
	}
	if !b.Allow() {
		t.Fatal("third call should still be allowed")
	}
	b.RecordFailure()
	if b.State() != breaker.Open {
		t.Fatalf("expected open, got %s", b.State())
	}
	if b.Allow() {
		t.Fatal("open breaker should reject before cooldown")
	}
}

func TestHalfOpenSuccessCloses(t *testing.T) {
	b := breaker.New("v", breaker.Config{FailureThreshold: 1, Cooldown: 20 * time.Millisecond})
	_ = b.Allow()
	b.RecordFailure()
	if b.State() != breaker.Open {
		t.Fatal("expected open")
	}
	time.Sleep(30 * time.Millisecond)
	if !b.Allow() {
		t.Fatal("should allow half-open trial")
	}
	if b.State() != breaker.HalfOpen {
		t.Fatalf("expected half_open, got %s", b.State())
	}
	if b.Allow() {
		t.Fatal("second half-open trial should be blocked")
	}
	b.RecordSuccess()
	if b.State() != breaker.Closed {
		t.Fatalf("expected closed, got %s", b.State())
	}
	if b.Failures() != 0 {
		t.Fatal("failures should reset")
	}
}

func TestHalfOpenFailureReopens(t *testing.T) {
	b := breaker.New("v", breaker.Config{FailureThreshold: 1, Cooldown: 20 * time.Millisecond})
	_ = b.Allow()
	b.RecordFailure()
	time.Sleep(30 * time.Millisecond)
	_ = b.Allow()
	b.RecordFailure()
	if b.State() != breaker.Open {
		t.Fatalf("expected open, got %s", b.State())
	}
	if b.Allow() {
		t.Fatal("should reject during new cooldown")
	}
}

func TestConcurrentAllowHalfOpen(t *testing.T) {
	b := breaker.New("v", breaker.Config{FailureThreshold: 1, Cooldown: 10 * time.Millisecond})
	_ = b.Allow()
	b.RecordFailure()
	time.Sleep(15 * time.Millisecond)

	var allowed int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.Allow() {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if allowed != 1 {
		t.Fatalf("expected exactly 1 half-open trial, got %d", allowed)
	}
}
