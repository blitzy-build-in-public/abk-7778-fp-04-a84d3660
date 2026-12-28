package reporter

import (
	"math"
	"slices"
	"sync"
	"testing"
	"time"
)

// fixedInstant is the instant every fake clock in this file reports. Backoff
// reads its clock only to seed the default jitter source, so the instant itself
// is arbitrary; holding it fixed is what makes a sequence identical on every
// run of the test rather than merely similar.
var fixedInstant = time.Date(2026, time.May, 4, 10, 15, 30, 0, time.UTC)

// fixedClock returns a clock that always reports the given instant, in the
// shape NewBackoffWithSource accepts.
func fixedClock(at time.Time) func() time.Time {
	return func() time.Time { return at }
}

// constantDraw returns a jitter source that always yields u. A draw of 0.5 is
// the midpoint of the unit interval, where the spread term (2u-1) is zero, so a
// test using it observes the bare exponential step with no jitter applied.
func constantDraw(u float64) func() float64 {
	return func() float64 { return u }
}

// newDeterministicBackoff returns a Backoff with the default policy and a fixed
// clock whose every jitter draw is the constant u.
func newDeterministicBackoff(u float64) *Backoff {
	return NewBackoffWithSource(fixedClock(fixedInstant), constantDraw(u))
}

// nominalFor returns the delay the default policy prescribes before any spread
// for the given zero-based attempt: 1s doubled per attempt and clamped to the
// 60s ceiling. It is derived rather than tabulated so that a wrong step count
// shows up in a failure message as a nominal a reader can check by hand.
func nominalFor(attempt int) time.Duration {
	nominal := DefaultBackoffMin
	for i := 0; i < attempt && nominal < DefaultBackoffMax; i++ {
		nominal *= 2
	}
	if nominal > DefaultBackoffMax {
		nominal = DefaultBackoffMax
	}
	return nominal
}

// sequenceOf drains n delays from b.
func sequenceOf(b *Backoff, n int) []time.Duration {
	out := make([]time.Duration, n)
	for i := range out {
		out[i] = b.Next()
	}
	return out
}

// TestBackoffSequence pins the exponential shape the plan states as numbers: a
// 1s floor, doubling per attempt, and a 60s ceiling. The midpoint draw removes
// the spread, so each delay is exactly its nominal value and the assertion can
// be an equality rather than a tolerance.
func TestBackoffSequence(t *testing.T) {
	t.Parallel()

	want := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		32 * time.Second,
		60 * time.Second, // a 64s nominal is clamped to the 60s ceiling
		60 * time.Second,
		60 * time.Second,
	}

	b := newDeterministicBackoff(0.5)

	for i, wantDelay := range want {
		call := i + 1
		if got := b.Next(); got != wantDelay {
			t.Errorf("call %d: Next() = %v, want %v", call, got, wantDelay)
		}
		// Attempts and Last are what a caller's log line names, so they must
		// describe the call that just returned.
		if got := b.Attempts(); got != call {
			t.Errorf("call %d: Attempts() = %d, want %d", call, got, call)
		}
		if got := b.Last(); got != wantDelay {
			t.Errorf("call %d: Last() = %v, want %v", call, got, wantDelay)
		}
	}
}

// TestBackoffJitterBounds fixes the two edges of the ±20% spread and proves the
// ceiling is a hard clamp rather than a soft target.
func TestBackoffJitterBounds(t *testing.T) {
	t.Parallel()

	// 800ms is the low edge of the first step, 1s * (1 - 0.2); 1.2s is the high
	// edge, 1s * (1 + 0.2). At the ceiling the low edge is 48s, 60s * 0.8, while
	// the high edge would be 72s and is therefore clamped to exactly 60s: the
	// ceiling, not the jitter, decides the largest delay the agent ever waits.
	extremes := []struct {
		name      string
		draw      float64
		first     time.Duration
		atCeiling time.Duration
	}{
		{name: "low extreme", draw: 0, first: 800 * time.Millisecond, atCeiling: 48 * time.Second},
		{name: "high extreme", draw: math.Nextafter(1, 0), first: 1200 * time.Millisecond, atCeiling: DefaultBackoffMax},
	}

	for _, tc := range extremes {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := newDeterministicBackoff(tc.draw)
			if got := b.Next(); got != tc.first {
				t.Fatalf("first step = %v, want %v", got, tc.first)
			}

			// The seventh call is the first whose nominal has reached the
			// ceiling: 1s doubled six times is 64s, clamped to 60s.
			var got time.Duration
			for i := 0; i < 6; i++ {
				got = b.Next()
			}
			if got != tc.atCeiling {
				t.Errorf("step at the ceiling = %v, want %v", got, tc.atCeiling)
			}
		})
	}

	// Every step of every draw must stay inside the bounds the doc comment
	// states: no lower than 80% of its nominal, no higher than the nominal plus
	// its 20% spread, and never above the 60s ceiling.
	t.Run("all steps stay inside the stated bounds", func(t *testing.T) {
		t.Parallel()

		draws := []float64{0, 0.1, 0.5, 0.9, math.Nextafter(1, 0)}
		for _, draw := range draws {
			b := newDeterministicBackoff(draw)
			for attempt := 0; attempt < 300; attempt++ {
				got := b.Next()
				nominal := nominalFor(attempt)
				lowest := nominal * 4 / 5
				highest := nominal + nominal/5
				if highest > DefaultBackoffMax {
					highest = DefaultBackoffMax
				}

				if got < lowest {
					t.Fatalf("draw %v, attempt %d: Next() = %v, below 0.8 * nominal (%v)", draw, attempt, got, lowest)
				}
				if got > highest {
					t.Fatalf("draw %v, attempt %d: Next() = %v, above the nominal plus its spread (%v)", draw, attempt, got, highest)
				}
				if got > DefaultBackoffMax {
					t.Fatalf("draw %v, attempt %d: Next() = %v, above the %v ceiling", draw, attempt, got, DefaultBackoffMax)
				}
			}
		}
	})
}

// TestBackoffReset covers the recovery path: a successful attempt returns the
// sequence to the floor instead of leaving the next failure waiting at 60s.
func TestBackoffReset(t *testing.T) {
	t.Parallel()

	b := newDeterministicBackoff(0.5)

	if got := b.Last(); got != 0 {
		t.Errorf("before the first call: Last() = %v, want 0", got)
	}

	// Five calls walk the sequence from 1s to 16s.
	for call := 1; call <= 5; call++ {
		b.Next()
		if got := b.Attempts(); got != call {
			t.Fatalf("call %d: Attempts() = %d, want %d", call, got, call)
		}
	}

	b.Reset()
	if got := b.Attempts(); got != 0 {
		t.Errorf("after Reset: Attempts() = %d, want 0", got)
	}
	if got := b.Last(); got != 0 {
		t.Errorf("after Reset: Last() = %v, want 0", got)
	}

	// A second Reset on an already-reset instance changes nothing, because the
	// recovery path may call it on every accepted report.
	b.Reset()
	if got := b.Attempts(); got != 0 {
		t.Errorf("after a repeated Reset: Attempts() = %d, want 0", got)
	}

	got := b.Next()
	if got < 800*time.Millisecond || got > 1200*time.Millisecond {
		t.Errorf("first step after Reset = %v, want within [800ms, 1.2s]", got)
	}
	if got != DefaultBackoffMin {
		t.Errorf("first step after Reset at the midpoint draw = %v, want %v", got, DefaultBackoffMin)
	}
	if attempts := b.Attempts(); attempts != 1 {
		t.Errorf("after the post-Reset call: Attempts() = %d, want 1", attempts)
	}
	if last := b.Last(); last != got {
		t.Errorf("after the post-Reset call: Last() = %v, want %v", last, got)
	}

	// The sequence that follows a Reset must be the original sequence again.
	resetSequence := append([]time.Duration{got}, sequenceOf(b, 3)...)
	wantSequence := sequenceOf(newDeterministicBackoff(0.5), 4)
	if !slices.Equal(resetSequence, wantSequence) {
		t.Errorf("sequence after Reset = %v, want %v", resetSequence, wantSequence)
	}
}

// TestBackoffNeverExceedsCeiling runs the sequence far past the ceiling at both
// jitter extremes. The exponent is capped rather than left to overflow, so the
// guard that matters here is that a long outage cannot wrap into a negative
// duration or an absurdly large one.
func TestBackoffNeverExceedsCeiling(t *testing.T) {
	t.Parallel()

	const calls = 10000

	for _, tc := range []struct {
		name string
		draw float64
	}{
		{name: "low extreme", draw: 0},
		{name: "high extreme", draw: math.Nextafter(1, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := newDeterministicBackoff(tc.draw)
			for call := 0; call < calls; call++ {
				got := b.Next()
				if got <= 0 {
					t.Fatalf("call %d: Next() = %v, want a positive delay", call, got)
				}
				if got > DefaultBackoffMax {
					t.Fatalf("call %d: Next() = %v, above the %v ceiling", call, got, DefaultBackoffMax)
				}
			}
			if got := b.Attempts(); got != calls {
				t.Errorf("Attempts() = %d, want %d", got, calls)
			}
		})
	}
}

// firstStepLow and firstStepHigh bound the first delay of the default policy:
// the 1s floor spread by ±20%, so 800ms at the low edge, 1s * (1 - 0.2), and
// 1.2s at the high edge, 1s * (1 + 0.2).
const (
	firstStepLow  = 800 * time.Millisecond
	firstStepHigh = 1200 * time.Millisecond
)

// requireWithinFirstStepBounds rejects a delay outside the default policy's
// first-step bounds, which is the check every instance that fell back to the
// defaults has to pass whatever draw its source produced.
func requireWithinFirstStepBounds(t *testing.T, label string, got time.Duration) {
	t.Helper()

	if got < firstStepLow || got > firstStepHigh {
		t.Errorf("%s = %v, want within [%v, %v]", label, got, firstStepLow, firstStepHigh)
	}
}

// TestBackoffZeroValue covers the instances nobody constructed: a zero-value
// Backoff and a constructor handed nil. Plan 0.14.1 forbids a panic outside
// startup validation, so each of them has to fall back to the defaults and
// still produce a bounded, positive delay.
func TestBackoffZeroValue(t *testing.T) {
	t.Parallel()

	t.Run("zero value behaves like the defaults", func(t *testing.T) {
		t.Parallel()

		var b Backoff
		requireWithinFirstStepBounds(t, "first step", b.Next())

		// Twenty further calls reach the ceiling, which proves the production
		// clock and jitter source were substituted for the two nil ones.
		var got time.Duration
		for i := 0; i < 20; i++ {
			got = b.Next()
			if got <= 0 || got > DefaultBackoffMax {
				t.Fatalf("call %d: Next() = %v, want within (0, %v]", i+2, got, DefaultBackoffMax)
			}
		}
		if got < 48*time.Second || got > DefaultBackoffMax {
			t.Errorf("step at the ceiling = %v, want within [48s, 60s]", got)
		}
		if attempts := b.Attempts(); attempts != 21 {
			t.Errorf("Attempts() = %d, want 21", attempts)
		}
	})

	t.Run("a ceiling below the floor is raised to the floor", func(t *testing.T) {
		t.Parallel()

		// A misconfiguration in either direction must still yield a bounded,
		// positive wait: the floor stays a floor and the delay never inverts.
		for _, tc := range []struct {
			name string
			draw float64
			want time.Duration
		}{
			{name: "midpoint draw holds the floor", draw: 0.5, want: 5 * time.Second},
			{name: "low draw floors at 80 percent of the floor", draw: 0, want: 4 * time.Second},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				b := newDeterministicBackoff(tc.draw)
				b.Min = 5 * time.Second
				b.Max = time.Second // below the floor on purpose

				for call := 1; call <= 3; call++ {
					if got := b.Next(); got != tc.want {
						t.Errorf("call %d: Next() = %v, want %v", call, got, tc.want)
					}
				}
			})
		}
	})

	t.Run("nil clock and nil source take the production defaults", func(t *testing.T) {
		t.Parallel()

		b := NewBackoffWithSource(nil, nil)
		requireWithinFirstStepBounds(t, "first step", b.Next())

		var got time.Duration
		for i := 0; i < 20; i++ {
			got = b.Next()
		}
		if got < 48*time.Second || got > DefaultBackoffMax {
			t.Errorf("step at the ceiling = %v, want within [48s, 60s]", got)
		}
	})

	t.Run("NewBackoff takes the production defaults", func(t *testing.T) {
		t.Parallel()

		b := NewBackoff()
		requireWithinFirstStepBounds(t, "first step", b.Next())
	})

	t.Run("a partially set instance keeps the value it was given", func(t *testing.T) {
		t.Parallel()

		// A source with no clock still gets the wall clock, and the draw it
		// returns still decides the step.
		sourceOnly := &Backoff{rnd: constantDraw(0.5)}
		if got := sourceOnly.Next(); got != DefaultBackoffMin {
			t.Errorf("source only: first step = %v, want %v", got, DefaultBackoffMin)
		}

		// A clock with no source seeds the production jitter from it, so the
		// same clock yields the same sequence twice.
		clockOnly := func() *Backoff { return &Backoff{clock: fixedClock(fixedInstant)} }
		first := sequenceOf(clockOnly(), 8)
		second := sequenceOf(clockOnly(), 8)
		if !slices.Equal(first, second) {
			t.Errorf("same clock yielded %v then %v, want identical sequences", first, second)
		}
	})
}

// TestBackoffPolicyDefaults covers the exported-field edge cases of the policy
// resolution and the out-of-range draws the unit-interval clamp exists for.
// Each case states the exact sequence it must produce, because the point of
// every substitution is that a nonsensical setting behaves like the documented
// default rather than like itself.
func TestBackoffPolicyDefaults(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		adjust func(*Backoff)
		draw   float64
		want   []time.Duration
	}{
		{
			name:   "a factor below one takes the default doubling",
			adjust: func(b *Backoff) { b.Factor = 0.5 },
			draw:   0.5,
			want:   []time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second},
		},
		{
			name:   "a NaN factor takes the default doubling",
			adjust: func(b *Backoff) { b.Factor = math.NaN() },
			draw:   0.5,
			want:   []time.Duration{1 * time.Second, 2 * time.Second},
		},
		{
			name:   "a factor of one holds a constant delay",
			adjust: func(b *Backoff) { b.Factor = 1 },
			draw:   0.5,
			want:   []time.Duration{1 * time.Second, 1 * time.Second, 1 * time.Second},
		},
		{
			name:   "a jitter above one is capped at one",
			adjust: func(b *Backoff) { b.Jitter = 5 },
			draw:   1,
			// 1s * (1 + 1*(2*1-1)) = 2s, then 2s * 2 = 4s: the cap, not 5.
			want: []time.Duration{2 * time.Second, 4 * time.Second},
		},
		{
			name:   "a capped jitter cannot push a step below its floor",
			adjust: func(b *Backoff) { b.Jitter = 5 },
			draw:   0,
			// 1s * (1 + 1*(0-1)) = 0, floored to 0.8 * nominal.
			want: []time.Duration{800 * time.Millisecond, 1600 * time.Millisecond},
		},
		{
			name:   "a zero jitter takes the default spread",
			adjust: func(b *Backoff) { b.Jitter = 0 },
			draw:   0,
			want:   []time.Duration{800 * time.Millisecond, 1600 * time.Millisecond},
		},
		{
			name:   "a NaN jitter takes the default spread",
			adjust: func(b *Backoff) { b.Jitter = math.NaN() },
			draw:   0,
			want:   []time.Duration{800 * time.Millisecond},
		},
		{
			name:   "a negative min takes the default floor",
			adjust: func(b *Backoff) { b.Min = -time.Second },
			draw:   0.5,
			want:   []time.Duration{1 * time.Second, 2 * time.Second},
		},
		{
			name:   "a negative max takes the default ceiling",
			adjust: func(b *Backoff) { b.Max = -time.Second },
			draw:   0.5,
			want: []time.Duration{
				1 * time.Second,
				2 * time.Second,
				4 * time.Second,
				8 * time.Second,
				16 * time.Second,
				32 * time.Second,
				60 * time.Second,
			},
		},
		{
			name: "a draw below zero is clamped to zero",
			draw: -2,
			want: []time.Duration{800 * time.Millisecond},
		},
		{
			name: "a draw above one is clamped to one",
			draw: 2,
			want: []time.Duration{1200 * time.Millisecond},
		},
		{
			name: "a NaN draw is treated as the neutral midpoint",
			draw: math.NaN(),
			want: []time.Duration{1 * time.Second},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := newDeterministicBackoff(tc.draw)
			if tc.adjust != nil {
				tc.adjust(b)
			}

			if got := sequenceOf(b, len(tc.want)); !slices.Equal(got, tc.want) {
				t.Errorf("sequence = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestBackoffReproducibleWithInjectedSource is the property the sibling
// packages rely on for their own deterministic reconnect tests: the injected
// source decides the sequence completely, so two instances built alike behave
// alike and two built differently do not.
func TestBackoffReproducibleWithInjectedSource(t *testing.T) {
	t.Parallel()

	const calls = 12

	t.Run("same clock and same source yield the same sequence", func(t *testing.T) {
		t.Parallel()

		first := sequenceOf(newDeterministicBackoff(0.37), calls)
		second := sequenceOf(newDeterministicBackoff(0.37), calls)
		if !slices.Equal(first, second) {
			t.Errorf("identical sources yielded %v then %v", first, second)
		}
	})

	t.Run("a fixed clock alone yields the same production jitter", func(t *testing.T) {
		t.Parallel()

		// With no explicit source the constructor seeds the production generator
		// from the clock, which is why a fixed clock is by itself enough to make
		// even the production jitter reproducible.
		first := sequenceOf(NewBackoffWithSource(fixedClock(fixedInstant), nil), calls)
		second := sequenceOf(NewBackoffWithSource(fixedClock(fixedInstant), nil), calls)
		if !slices.Equal(first, second) {
			t.Fatalf("identical clocks yielded %v then %v", first, second)
		}

		for i, got := range first {
			if got <= 0 || got > DefaultBackoffMax {
				t.Fatalf("call %d: Next() = %v, want within (0, %v]", i+1, got, DefaultBackoffMax)
			}
		}

		// A source that always returned the midpoint would reproduce the bare
		// doubling and defeat the spread the fleet needs; the seeded generator
		// must not be that.
		if bare := sequenceOf(newDeterministicBackoff(0.5), calls); slices.Equal(first, bare) {
			t.Errorf("seeded sequence %v is the unspread midpoint sequence %v", first, bare)
		}
	})

	t.Run("different sources diverge", func(t *testing.T) {
		t.Parallel()

		first := sequenceOf(newDeterministicBackoff(0.25), calls)
		second := sequenceOf(newDeterministicBackoff(0.75), calls)
		if slices.Equal(first, second) {
			t.Errorf("two different sources both yielded %v", first)
		}
	})

	t.Run("clocks one nanosecond apart seed different production jitter", func(t *testing.T) {
		t.Parallel()

		first := sequenceOf(NewBackoffWithSource(fixedClock(fixedInstant), nil), calls)
		second := sequenceOf(NewBackoffWithSource(fixedClock(fixedInstant.Add(time.Nanosecond)), nil), calls)
		if slices.Equal(first, second) {
			t.Errorf("clocks one nanosecond apart both yielded %v", first)
		}
	})
}

// TestBackoffConcurrentUse exercises the guarantee the production file states:
// Next, Reset, Attempts and Last are safe for concurrent use, because the
// control channel may share one instance between its reader and writer
// goroutines. It is the test that fails under -race if the mutex ever stops
// guarding the attempt state.
func TestBackoffConcurrentUse(t *testing.T) {
	t.Parallel()

	const (
		goroutines   = 8
		perGoroutine = 250
	)

	t.Run("concurrent Next and accessors", func(t *testing.T) {
		t.Parallel()

		b := newDeterministicBackoff(0.37)

		var wg sync.WaitGroup
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < perGoroutine; i++ {
					if got := b.Next(); got <= 0 || got > DefaultBackoffMax {
						t.Errorf("Next() = %v, want within (0, %v]", got, DefaultBackoffMax)
					}
					// Every caller has incremented the count by returning from
					// its own Next, so both accessors must see a live value.
					if attempts := b.Attempts(); attempts <= 0 {
						t.Errorf("Attempts() = %d, want a positive count", attempts)
					}
					if last := b.Last(); last <= 0 || last > DefaultBackoffMax {
						t.Errorf("Last() = %v, want within (0, %v]", last, DefaultBackoffMax)
					}
				}
			}()
		}
		wg.Wait()

		if got := b.Attempts(); got != goroutines*perGoroutine {
			t.Errorf("Attempts() = %d, want %d", got, goroutines*perGoroutine)
		}
	})

	t.Run("Reset racing Next", func(t *testing.T) {
		t.Parallel()

		b := newDeterministicBackoff(0.37)

		var wg sync.WaitGroup
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < perGoroutine; i++ {
					if got := b.Next(); got <= 0 || got > DefaultBackoffMax {
						t.Errorf("Next() = %v, want within (0, %v]", got, DefaultBackoffMax)
					}
				}
			}()
		}
		for i := 0; i < perGoroutine; i++ {
			b.Reset()
			_ = b.Attempts()
		}
		wg.Wait()

		// Whatever the interleaving, a Reset leaves the next step at the floor.
		b.Reset()
		requireWithinFirstStepBounds(t, "first step after Reset", b.Next())
	})
}
