//go:build game

package game

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"math"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	tickRate    = 60
	tick        = time.Second / tickRate
	payloadSize = 128
	warmup      = tickRate
)

var (
	players = flag.Int("players", 20, "players per room")
	ticks   = flag.Int("ticks", 600, "measured updates per player after one second of warmup")
	maxLate = flag.Float64("max-late", 1, "maximum percent late or missing")
)

func TestConcurrentAdmission(t *testing.T) {
	join(t, roomConfig{players: 20, workers: 1, maintenanceMS: 10})
}

// A fresh process releases all workers at the same time. Their QUIC contexts
// share picoquic's process-wide TLS provider initialization.
func TestMultiWorkerAdmission(t *testing.T) {
	join(t, roomConfig{players: 20, workers: 4, maintenanceMS: 10})
}

// The SDK routes by local channel, so two participants can use different
// channel numbers for the same room. Keep the benchmark below on the raw path.
func TestSDKDatagrams(t *testing.T) {
	cs := join(t, roomConfig{players: 2, workers: 1, maintenanceMS: 10})
	verifyDatagrams(t, cs)
}

func verifyDatagrams(t *testing.T, cs []*client.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for i, c := range cs {
		check(t, c.SendDatagram(channel(i), []byte{byte(i)}))
		ch, payload, err := cs[1-i].ReceiveDatagram(ctx)
		check(t, err)
		if ch != channel(1-i) || len(payload) != 1 || payload[0] != byte(i) {
			t.Fatalf("bad datagram on channel %d: %x", ch, payload)
		}
	}
	for i, c := range cs {
		check(t, c.UnbindChannel(ctx, channel(i)))
	}
}

// A long maintenance interval should not affect a healthy backend response.
func TestBackendWakeup(t *testing.T) {
	cs := join(t, roomConfig{players: 2, workers: 1, maintenanceMS: 250})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var rtts []time.Duration
	for i := 0; i < 24; i++ {
		start := time.Now()
		b, err := cs[i%2].Request(ctx, 1, 0, []byte("echo"))
		check(t, err)
		if string(b) != "echo" {
			t.Fatalf("echo %q", b)
		}
		rtts = append(rtts, time.Since(start))
	}
	sort.Slice(rtts, func(i, j int) bool { return rtts[i] < rtts[j] })
	t.Logf("maintenance=250ms echo p50=%v p95=%v", rtts[11], rtts[22])
	if rtts[22] >= 50*time.Millisecond {
		t.Fatal("reply waited for a maintenance tick")
	}
}

type receiver struct {
	delays                []time.Duration
	reordered, duplicates int
	err                   error
}

func (r *receiver) receive(ctx context.Context, conn *quic.Conn, epoch time.Time, me, n, frames int) error {
	last := make([]int, n)
	for {
		data, err := conn.ReceiveDatagram(ctx)
		arrival := time.Since(epoch)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		ch, b, err := protocol.ParseDatagram(data)
		if err != nil || ch != channel(me) || len(b) != payloadSize {
			return fmt.Errorf("invalid datagram to %d", me)
		}
		sender := int(binary.BigEndian.Uint16(b))
		seq := int(binary.BigEndian.Uint32(b[2:]))
		sent := time.Duration(binary.BigEndian.Uint64(b[6:]))
		if sender >= n || sender == me || seq >= frames+warmup || sent < 0 || sent > arrival || b[len(b)-1] != byte(sender+seq) {
			return fmt.Errorf("invalid state %d to %d at %d", sender, me, seq)
		}
		if seq < warmup {
			continue
		}
		idx := (seq-warmup)*n + sender
		if r.delays[idx] != 0 {
			r.duplicates++
			continue
		}
		if seq <= last[sender] {
			r.reordered++
		} else {
			last[sender] = seq
		}
		r.delays[idx] = arrival - sent
	}
}

func TestRoom(t *testing.T) {
	n, frames := *players, *ticks
	if n < 2 || n > 128 || frames < 1 || frames > 36000 || n*n*frames > 10_000_000 {
		t.Fatal("invalid workload (2..128 players, 1..36000 ticks, up to 10M measurement slots)")
	}
	if math.IsNaN(*maxLate) || *maxLate < 0 || *maxLate > 100 {
		t.Fatal("-max-late must be a percentage between 0 and 100")
	}
	for _, pattern := range []string{"burst", "staggered"} {
		t.Run(pattern, func(t *testing.T) {
			runRoom(t, n, frames, pattern == "staggered")
		})
	}
}

func runRoom(t *testing.T, n, frames int, stagger bool) {
	cs := join(t, roomConfig{players: n, workers: 1, maintenanceMS: 10})
	var stopClock func() clockReport
	if *observeClock {
		stopClock = startClock(t)
	}
	epoch := time.Now()
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	receivers := make([]receiver, n)
	for i, c := range cs {
		r := &receivers[i]
		r.delays = make([]time.Duration, n*frames)
		wg.Go(func() { r.err = r.receive(ctx, c.Conn(), epoch, i, n, frames) })
	}
	// Stop readers even if sending fails. The observation window is outside
	// the offered-rate calculation but late deliveries always count.
	var load offeredLoad
	func() {
		defer wg.Wait()
		defer cancel()
		load = sendUpdates(t, cs, epoch, frames, stagger)
		time.Sleep(1500 * time.Millisecond)
	}()
	if stopClock != nil {
		stopClock().summarize(t, load.sentAt, receivers)
	}
	report(t, receivers, frames, load)
}

type offeredLoad struct {
	maxSlip time.Duration
	rateHz  float64
	sentAt  []int64 // Wall clock only for cross-process correlation, never for the latency gate.
}

// A monotonic absolute schedule avoids timer drift. If the generator is
// preempted for a whole tick, rebase the clock instead of replaying stale
// ticks back-to-back. Still send every sample and report the achieved rate.
func sendUpdates(t *testing.T, cs []*client.Client, epoch time.Time, frames int, stagger bool) offeredLoad {
	t.Helper()
	n := len(cs)
	start := time.Now().Add(50 * time.Millisecond)
	var measured time.Time
	var load offeredLoad
	if *observeClock {
		load.sentAt = make([]int64, n*frames)
	}
	for seq := 0; seq < warmup+frames; seq++ {
		for off := 0; off < n; off++ {
			i := (seq + off) % n
			due := start.Add(time.Duration(seq) * time.Second / tickRate)
			if stagger {
				i = off
				due = start.Add(time.Duration(seq*n+off) * time.Second / (tickRate * time.Duration(n)))
			}
			if stagger || off == 0 {
				time.Sleep(time.Until(due))
			}
			var payload [payloadSize]byte
			binary.BigEndian.PutUint16(payload[:], uint16(i))
			binary.BigEndian.PutUint32(payload[2:], uint32(seq))
			payload[len(payload)-1] = byte(i + seq)
			now := time.Now()
			binary.BigEndian.PutUint64(payload[6:], uint64(now.Sub(epoch)))
			if seq == warmup && off == 0 {
				measured = now
			}
			slip := now.Sub(due)
			if seq >= warmup {
				load.maxSlip = max(load.maxSlip, slip)
				if load.sentAt != nil {
					load.sentAt[(seq-warmup)*n+i] = now.UnixNano()
				}
			}
			if slip >= tick {
				start = start.Add(slip)
			}
			frame, err := protocol.AppendDatagram(nil, channel(i), payload[:])
			if err != nil {
				t.Fatal(err)
			}
			if err := cs[i].Conn().SendDatagram(frame); err != nil {
				t.Fatalf("player %d tick %d: %v", i, seq, err)
			}
		}
	}
	time.Sleep(time.Until(start.Add(time.Duration(warmup+frames) * time.Second / tickRate)))
	load.rateHz = float64(frames) / time.Since(measured).Seconds()
	return load
}

func report(t *testing.T, receivers []receiver, frames int, load offeredLoad) {
	t.Helper()
	n := len(receivers)
	expected := n * (n - 1) * frames
	delays := make([]time.Duration, 0, expected)
	var late, reordered, duplicates int
	for i, r := range receivers {
		check(t, r.err)
		reordered += r.reordered
		duplicates += r.duplicates
		for index, d := range r.delays {
			if index%n == i || d == 0 {
				continue
			}
			delays = append(delays, d)
			if d > tick {
				late++
			}
		}
	}
	if len(delays) == 0 {
		t.Fatal("no data received")
	}
	sort.Slice(delays, func(i, j int) bool { return delays[i] < delays[j] })
	percentile := func(q int) time.Duration { return delays[(q*len(delays)-1)/100] }
	missing := expected - len(delays)
	missRate := 100 * float64(missing+late) / float64(expected)
	t.Logf("players=%d expected=%d missing=%d late=%d expired=%.3f%% reordered=%d duplicates=%d p50=%v p95=%v p99=%v offered_hz=%.2f sender_max_slip=%v",
		n, expected, missing, late, missRate, reordered, duplicates, percentile(50), percentile(95), percentile(99), load.rateHz, load.maxSlip)
	if load.rateHz < tickRate*0.95 {
		t.Errorf("load generator achieved %.2f Hz, below 95%% of %d Hz", load.rateHz, tickRate)
	}
	if missRate > *maxLate || duplicates != 0 {
		t.Errorf("delivery budget exceeded (max late or missing %.3f%%, no duplicates)", *maxLate)
	}
}
