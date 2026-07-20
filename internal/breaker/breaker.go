package breaker

import (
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
	name      string
	cfg       Config
	state     atomic.Int32 // State
	failures  atomic.Int32 // consecutive failures
	openedAt  atomic.Int64 // unix nanos when moved to Open
	halfOpen  atomic.Bool  // true while a Half-Open trial is in flight
	onChange  func(name string, state State)
}

func New(name string, cfg Config) *Breaker {
	cfg = cfg.withDefaults()
	b := &Breaker{name: name, cfg: cfg}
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
		if time.Since(opened) < b.cfg.Cooldown {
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
	b.openedAt.Store(time.Now().UnixNano())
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
	mu       sync.RWMutex
	breakers map[string]*Breaker
	onChange func(name string, state State)
}

func NewRegistry(cfg Config, onChange func(name string, state State)) *Registry {
	return &Registry{
		cfg:      cfg.withDefaults(),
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
	b = New(vendor, r.cfg)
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
