package breaker

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// State represents circuit breaker state.
type State int32

const (
	Closed   State = 0
	Open     State = 1
	HalfOpen State = 2
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

// ErrOpen is returned by Execute when the breaker rejects a call.
var ErrOpen = errors.New("circuit breaker open")

// Clock abstracts time for deterministic cooldown tests.
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// FakeClock is a manually advancing clock for tests.
type FakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func NewFakeClock(t time.Time) *FakeClock {
	return &FakeClock{t: t}
}

func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func (c *FakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

// Config controls trip threshold and cooldown.
type Config struct {
	FailureThreshold int           // consecutive failures before Open (default 5)
	Cooldown         time.Duration // how long to stay Open before Half-Open (default 30s)
}

func (c Config) withDefaults() Config {
	if c.FailureThreshold <= 0 {
		c.FailureThreshold = 5
	}
	if c.Cooldown <= 0 {
		c.Cooldown = 30 * time.Second
	}
	return c
}

// Breaker is a per-vendor circuit breaker using atomics (no mutex on hot path).
type Breaker struct {
	name     string
	cfg      Config
	clock    Clock
	state    atomic.Int32 // State
	failures atomic.Int32 // consecutive failures
	openedAt atomic.Int64 // unix nanos when moved to Open
	halfOpen atomic.Bool  // true while a Half-Open trial is in flight
	onChange func(name string, state State)
}

func New(name string, cfg Config) *Breaker {
	return NewWithClock(name, cfg, nil)
}

func NewWithClock(name string, cfg Config, clock Clock) *Breaker {
	cfg = cfg.withDefaults()
	if clock == nil {
		clock = realClock{}
	}
	b := &Breaker{name: name, cfg: cfg, clock: clock}
	b.state.Store(int32(Closed))
	return b
}

func (b *Breaker) Name() string { return b.name }

func (b *Breaker) State() State {
	return State(b.state.Load())
}

func (b *Breaker) Failures() int32 {
	return b.failures.Load()
}

// Allow reports whether a call may proceed.
// Open breakers reject immediately until cooldown elapses, then admit one Half-Open trial.
func (b *Breaker) Allow() bool {
	switch State(b.state.Load()) {
	case Closed:
		return true
	case Open:
		opened := time.Unix(0, b.openedAt.Load())
		if b.clock.Now().Sub(opened) < b.cfg.Cooldown {
			return false
		}
		// Transition Open -> HalfOpen and admit a single trial.
		if b.state.CompareAndSwap(int32(Open), int32(HalfOpen)) {
			b.halfOpen.Store(true)
			b.notify(HalfOpen)
			return true
		}
		// Lost the race: someone else transitioned; only allow if we hold the trial slot.
		return b.halfOpen.CompareAndSwap(false, true) && State(b.state.Load()) == HalfOpen
	case HalfOpen:
		// Only one trial request at a time.
		return b.halfOpen.CompareAndSwap(false, true)
	default:
		return false
	}
}

// Execute runs fn only when the breaker allows it.
// Rejected calls return ErrOpen without invoking fn.
func (b *Breaker) Execute(fn func() error) error {
	if !b.Allow() {
		return ErrOpen
	}
	err := fn()
	if err != nil {
		b.RecordFailure()
		return err
	}
	b.RecordSuccess()
	return nil
}

// RecordSuccess resets the breaker to Closed.
func (b *Breaker) RecordSuccess() {
	b.failures.Store(0)
	b.halfOpen.Store(false)
	prev := State(b.state.Swap(int32(Closed)))
	if prev != Closed {
		b.notify(Closed)
	}
}

// RecordFailure increments consecutive failures and may trip/reopen the breaker.
func (b *Breaker) RecordFailure() {
	state := State(b.state.Load())
	if state == HalfOpen {
		b.halfOpen.Store(false)
		b.tripOpen()
		return
	}

	n := b.failures.Add(1)
	if int(n) >= b.cfg.FailureThreshold {
		b.tripOpen()
	}
}

func (b *Breaker) tripOpen() {
	b.openedAt.Store(b.clock.Now().UnixNano())
	prev := State(b.state.Swap(int32(Open)))
	if prev != Open {
		b.notify(Open)
	}
}

func (b *Breaker) notify(s State) {
	if b.onChange != nil {
		b.onChange(b.name, s)
	}
}

// Snapshot is a read-only view for APIs/metrics.
type Snapshot struct {
	Vendor           string `json:"vendor"`
	State            string `json:"state"`
	StateCode        int    `json:"state_code"`
	ConsecutiveFails int32  `json:"consecutive_failures"`
	FailureThreshold int    `json:"failure_threshold"`
	CooldownSeconds  int    `json:"cooldown_seconds"`
	OpenedAt         string `json:"opened_at,omitempty"`
}

func (b *Breaker) Snapshot() Snapshot {
	s := Snapshot{
		Vendor:           b.name,
		State:            b.State().String(),
		StateCode:        int(b.State()),
		ConsecutiveFails: b.Failures(),
		FailureThreshold: b.cfg.FailureThreshold,
		CooldownSeconds:  int(b.cfg.Cooldown.Seconds()),
	}
	if opened := b.openedAt.Load(); opened > 0 && b.State() != Closed {
		s.OpenedAt = time.Unix(0, opened).UTC().Format(time.RFC3339Nano)
	}
	return s
}

// Registry holds one breaker per vendor name.
type Registry struct {
	cfg      Config
	clock    Clock
	mu       sync.RWMutex
	breakers map[string]*Breaker
	onChange func(name string, state State)
}

func NewRegistry(cfg Config, onChange func(name string, state State)) *Registry {
	return NewRegistryWithClock(cfg, onChange, nil)
}

func NewRegistryWithClock(cfg Config, onChange func(name string, state State), clock Clock) *Registry {
	if clock == nil {
		clock = realClock{}
	}
	return &Registry{
		cfg:      cfg.withDefaults(),
		clock:    clock,
		breakers: make(map[string]*Breaker),
		onChange: onChange,
	}
}

func (r *Registry) Get(vendor string) *Breaker {
	r.mu.RLock()
	b, ok := r.breakers[vendor]
	r.mu.RUnlock()
	if ok {
		return b
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if b, ok = r.breakers[vendor]; ok {
		return b
	}
	b = NewWithClock(vendor, r.cfg, r.clock)
	b.onChange = r.onChange
	r.breakers[vendor] = b
	return b
}

func (r *Registry) Snapshots() []Snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Snapshot, 0, len(r.breakers))
	for _, b := range r.breakers {
		out = append(out, b.Snapshot())
	}
	return out
}
