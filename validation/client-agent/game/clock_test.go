//go:build game

package game

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"testing"
	"time"
)

var observeClock = flag.Bool("observe-clock", false, "correlate delivery deadlines with an independent 1 ms clock probe")

// The probe runs in a separate process so the client's Go scheduler and GC
// do not directly control its sampling. It never changes the pass criteria.
type clockGap struct {
	Start int64
	End   int64
}

type clockReport struct {
	Start int64
	End   int64
	Gaps  []clockGap
}

func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == "sample-clock" {
		if err := sampleClock(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

func sampleClock() error {
	done := make(chan struct{})
	go func() {
		var b [1]byte
		_, _ = os.Stdin.Read(b[:]) // The parent closes the pipe after the observation window.
		close(done)
	}()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	prev := time.Now()
	report := clockReport{Start: prev.UnixNano()}
	for {
		select {
		case <-done:
			report.End = time.Now().UnixNano()
			return json.NewEncoder(os.Stdout).Encode(report)
		case <-ticker.C:
			// A tick's scheduled timestamp hides the delay we want to observe.
			now := time.Now()
			if now.UnixNano() < prev.UnixNano() {
				return fmt.Errorf("wall clock moved backwards while sampling")
			}
			if now.Sub(prev) >= 3*time.Millisecond {
				report.Gaps = append(report.Gaps, clockGap{Start: prev.UnixNano(), End: now.UnixNano()})
			}
			prev = now
		}
	}
}

func startClock(t *testing.T) func() clockReport {
	t.Helper()
	var output bytes.Buffer
	cmd := exec.CommandContext(t.Context(), os.Args[0], "sample-clock")
	cmd.Stdout, cmd.Stderr = &output, os.Stderr
	stop, err := cmd.StdinPipe()
	check(t, err)
	check(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = stop.Close()
			_ = cmd.Wait()
		}
	})
	return func() clockReport {
		t.Helper()
		check(t, stop.Close())
		check(t, cmd.Wait())
		var report clockReport
		check(t, json.Unmarshal(output.Bytes(), &report))
		return report
	}
}

// Use a fixed one-tick window for *every* send. Looking until actual arrival
// would give a slow message a greater chance to overlap an unrelated pause.
func (c clockReport) bucket(sent int64) int {
	i := sort.Search(len(c.Gaps), func(i int) bool { return c.Gaps[i].End > sent })
	bucket := 0
	for ; i < len(c.Gaps) && c.Gaps[i].Start < sent+int64(tick); i++ {
		if c.Gaps[i].End-c.Gaps[i].Start >= int64(8*time.Millisecond) {
			return 2
		}
		bucket = 1
	}
	return bucket
}

func (c clockReport) summarize(t *testing.T, sent []int64, receivers []receiver) {
	t.Helper()
	var expected, expired [3]int
	for i, at := range sent {
		if at < c.Start || at+int64(tick) > c.End {
			t.Fatal("clock probe did not cover the entire workload")
		}
		b := c.bucket(at)
		for dest, receiver := range receivers {
			if i%len(receivers) == dest {
				continue
			}
			expected[b]++
			if d := receiver.delays[i]; d == 0 || d > tick {
				expired[b]++
			}
		}
	}
	for i, label := range []string{"[0,3)", "[3,8)", "[8,+inf)"} {
		t.Logf("clock_gap_ms=%s expected=%d late_or_missing=%d", label, expected[i], expired[i])
	}
}

func TestClockWindows(t *testing.T) {
	ms := int64(time.Millisecond)
	c := clockReport{Gaps: []clockGap{{0, 4 * ms}, {4*ms + int64(tick), 30 * ms}}}
	for sent, want := range map[int64]int{0: 1, 4 * ms: 0, 4*ms + 1: 2, 30 * ms: 0} {
		if got := c.bucket(sent); got != want {
			t.Fatalf("at %d: got %d, want %d", sent, got, want)
		}
	}
}
