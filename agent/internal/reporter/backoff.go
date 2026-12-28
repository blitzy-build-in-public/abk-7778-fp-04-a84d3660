package reporter

import (
	"math"
	"math/rand/v2"
	"sync"
	"time"
)

// The default retry policy shared by every outbound retry in the agent. The
// numbers follow the report cadence rather than a generic recipe: an agent
// reports every 30 seconds, so a one-second first retry recovers from a
// momentary blip inside the same report cycle, while a sixty-second ceiling
// keeps a long control-plane outage from turning into a request storm against a
// backend that is already struggling. The ±20% spread is what stops a fleet of
// agents that lost the same backend from retrying in lockstep when it returns.
const (
	// DefaultBackoffMin is the delay before the first retry, and the floor that
	// Reset returns to.
	DefaultBackoffMin = 1 * time.Second

	// DefaultBackoffMax is the hard ceiling no retry delay exceeds.
	DefaultBackoffMax = 60 * time.Second

	// DefaultBackoffFactor is the multiplier applied to the nominal delay on
	// every attempt.
	DefaultBackoffFactor = 2.0

	// DefaultBackoffJitter is the fractional spread applied to the nominal
	// delay: 0.2 spreads every step across ±20% of its nominal value.
	DefaultBackoffJitter = 0.2
)

// maxBackoffExponent bounds the exponent handed to math.Pow. Attempt counts grow
// for as long as an outage lasts, and an exponent of a few hundred already
// overflows float64 for a factor of 2; capping it keeps the arithmetic finite so
// that the ceiling clamp, not an infinity, is what decides the delay.
const maxBackoffExponent = 32

// backoffFloorFraction is the smallest fraction of the nominal delay a jittered
// step may take. With the default ±20% jitter it is exactly the jitter's own
// lower bound; it also absorbs the float rounding that would otherwise let a
// delay land a nanosecond below it.
const backoffFloorFraction = 0.8

// pcgSecondWord is the odd constant mixed into the second word of the PCG seed,
// so the two halves of the generator state are never equal.
const pcgSecondWord = 0x9e3779b97f4a7c15

// Backoff produces the delay between failed attempts: exponential growth from
// Min up to Max with a Jitter spread, returning to the floor after a success.
// It lives in this package so that the report retry loop, the log tailer and the
// control channel share one retry shape.
//
// The exported fields are the policy. Packages that need different bounds set
// them once, before the first call to Next; the mutex guards the attempt state,
// not the policy, so changing the fields concurrently with Next is not
// synchronised.
//
// Next, Reset, Attempts and Last are safe for concurrent use, because the
// control channel may share one instance between its reader and writer
// goroutines.
type Backoff struct {
	Min    time.Duration
	Max    time.Duration
	Factor float64
	Jitter float64

	mu       sync.Mutex
	clock    func() time.Time
	rnd      func() float64
	attempts int
	last     time.Duration
}

// NewBackoff returns a Backoff with the default policy, the wall clock, and a
// jitter source seeded from time.Now().UnixNano().
func NewBackoff() *Backoff {
	return NewBackoffWithSource(nil, nil)
}

// NewBackoffWithSource returns a Backoff with the default policy whose clock and
// jitter source are injectable. Both are used, which is what makes a test
// deterministic: a fixed clock seeds the production jitter source with a fixed
// value, so that clock alone yields a fixed jitter sequence, and an explicit
// source decides every draw.
//
// A nil argument keeps the production behaviour for that argument alone —
// time.Now for the clock, a source seeded from clock().UnixNano() for the jitter
// — so neither can become a nil call later.
func NewBackoffWithSource(clock func() time.Time, rnd func() float64) *Backoff {
	if clock == nil {
		clock = time.Now
	}

	b := &Backoff{
		Min:    DefaultBackoffMin,
		Max:    DefaultBackoffMax,
		Factor: DefaultBackoffFactor,
		Jitter: DefaultBackoffJitter,
		clock:  clock,
	}
	if rnd != nil {
		b.rnd = rnd
	} else {
		b.rnd = seededJitterSource(clock())
	}

	return b
}

// seededJitterSource returns a uniform source over [0,1) seeded from the given
// clock reading, so the production sequence is reproducible for a fixed clock.
// It uses math/rand/v2's PCG generator rather than the global generator of
// math/rand: the algorithm is specified, so the draws for a seed do not move
// with the standard library's process-wide state, and nothing here touches that
// global state.
//
// The returned source is a *rand.Rand method value and is not itself safe for
// concurrent use; Next calls it under b.mu.
func seededJitterSource(now time.Time) func() float64 {
	seed := uint64(now.UnixNano())
	return rand.New(rand.NewPCG(seed, seed^pcgSecondWord)).Float64
}

// Next returns the delay to wait before the next retry.
//
// The nominal step for the nth call is Min*Factor^(n-1), clamped to Max before
// any spread is applied, then spread by Jitter and finally clamped into
// [0.8*nominal, Max]. The ceiling is therefore hard: a jittered value above Max
// returns Max. The floor of the first step is 80% of one second, so with a
// source returning 0.5 (no spread) the sequence is exactly
// 1s, 2s, 4s, 8s, 16s, 32s, 60s, 60s, 60s...
func (b *Backoff) Next() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	minDelay, maxDelay, factor, jitter := b.policy()
	b.ensureSourceLocked()

	nominal := float64(minDelay) * math.Pow(factor, float64(min(b.attempts, maxBackoffExponent)))
	if math.IsNaN(nominal) || nominal > float64(maxDelay) {
		nominal = float64(maxDelay)
	}

	delay := nominal * (1 + jitter*(2*unitInterval(b.rnd())-1))

	floor := nominal * backoffFloorFraction
	if delay < floor {
		delay = floor
	}
	if delay > float64(maxDelay) {
		delay = float64(maxDelay)
	}

	b.attempts++
	b.last = time.Duration(delay)

	return b.last
}

// Reset returns the backoff to its floor after a successful attempt.
func (b *Backoff) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.attempts = 0
	b.last = 0
}

// Attempts reports how many delays Next has produced since construction or the
// last Reset, so a caller's log line can name the attempt that failed without
// re-deriving the count.
func (b *Backoff) Attempts() int {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.attempts
}

// Last reports the delay the most recent Next returned, or zero before the first
// call and after Reset, so a log line can state how long the caller waited
// alongside the attempt count.
func (b *Backoff) Last() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.last
}

// policy resolves the effective retry policy, substituting the defaults for any
// field left at its zero or nonsensical value. It is why a zero-value Backoff
// behaves exactly like one built by NewBackoff, and why the exported fields can
// be overridden without the type having to validate them at a call site.
func (b *Backoff) policy() (minDelay, maxDelay time.Duration, factor, jitter float64) {
	minDelay = b.Min
	if minDelay <= 0 {
		minDelay = DefaultBackoffMin
	}

	maxDelay = b.Max
	if maxDelay <= 0 {
		maxDelay = DefaultBackoffMax
	}
	// A ceiling below the floor is raised to the floor, so that the floor stays
	// a floor and the delay never collapses to zero.
	if maxDelay < minDelay {
		maxDelay = minDelay
	}

	factor = b.Factor
	// A factor below 1 would shrink the delay with every attempt, which is not a
	// backoff, and a NaN factor would poison every arithmetic step it touches.
	// Exactly 1 is kept: it asks for a constant delay.
	if math.IsNaN(factor) || factor < 1 {
		factor = DefaultBackoffFactor
	}

	jitter = b.Jitter
	// Zero is indistinguishable from an unset field, so it takes the default with
	// it; a caller that wants an unspread step sets a vanishingly small positive
	// value. A spread above 1 (more than ±100%) is capped at 1, and the [floor,
	// Max] clamp in Next bounds the result whatever it is.
	switch {
	case math.IsNaN(jitter) || jitter <= 0:
		jitter = DefaultBackoffJitter
	case jitter > 1:
		jitter = 1
	}

	return minDelay, maxDelay, factor, jitter
}

// ensureSourceLocked gives a zero-value Backoff the production clock and jitter
// source. The constructors do this already; it runs here so that a Backoff that
// was never built by one still behaves like the defaults instead of calling a
// nil function value. The caller holds b.mu.
func (b *Backoff) ensureSourceLocked() {
	if b.clock == nil {
		b.clock = time.Now
	}
	if b.rnd == nil {
		b.rnd = seededJitterSource(b.clock())
	}
}

// unitInterval clamps a jitter draw into [0,1]. The source is injected and under
// no obligation to stay in range, and an out-of-range or NaN draw would
// otherwise reach the duration conversion as a negative or undefined value; NaN
// is answered with the neutral midpoint, which leaves the step unspread.
func unitInterval(u float64) float64 {
	switch {
	case math.IsNaN(u):
		return 0.5
	case u < 0:
		return 0
	case u > 1:
		return 1
	default:
		return u
	}
}
