// Package progress provides a lightweight, thread-safe terminal progress bar.
package progress

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

const (
	barWidth    = 24
	minInterval = 200 * time.Millisecond
)

// Bar renders live transfer progress, throughput (MiB/s), and ETA.
type Bar struct {
	mu      sync.Mutex
	label   string
	total   int64
	current int64
	start   time.Time
	lastLog time.Time
	out     io.Writer
	closed  bool
}

// New creates a progress bar writing to out. If out is nil, updates are no-ops.
func New(label string, totalBytes int64, out io.Writer) *Bar {
	now := time.Now()
	return &Bar{
		label: label,
		total: totalBytes,
		start: now,
		out:   out,
	}
}

// Add increments completed bytes and refreshes the rendered line when throttled interval passes.
func (b *Bar) Add(n int64) {
	if b == nil || b.out == nil || n <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.current += n
	if b.total > 0 && b.current > b.total {
		b.current = b.total
	}
	now := time.Now()
	if now.Sub(b.lastLog) >= minInterval || (b.total > 0 && b.current >= b.total) {
		b.renderLocked(now, false)
		b.lastLog = now
	}
}

// Finish prints the final 100% (or current) line followed by a newline.
func (b *Bar) Finish() {
	if b == nil || b.out == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	b.renderLocked(time.Now(), true)
}

func (b *Bar) renderLocked(now time.Time, done bool) {
	elapsed := now.Sub(b.start).Seconds()
	rateMiB := 0.0
	if elapsed > 0 {
		rateMiB = (float64(b.current) / (1024 * 1024)) / elapsed
	}
	curMiB := float64(b.current) / (1024 * 1024)

	var line string
	if b.total > 0 {
		pct := float64(b.current) / float64(b.total)
		if pct > 1 {
			pct = 1
		}
		filled := int(pct * barWidth)
		bar := strings.Repeat("█", filled) + strings.Repeat("░", barWidth-filled)
		totalMiB := float64(b.total) / (1024 * 1024)
		etaStr := "--"
		if done {
			etaStr = fmt.Sprintf("%.2fs", elapsed)
		} else if rateMiB > 0 {
			rem := totalMiB - curMiB
			if rem < 0 {
				rem = 0
			}
			etaStr = fmt.Sprintf("ETA %.1fs", rem/rateMiB)
		}
		line = fmt.Sprintf("\r%s [%s] %5.1f%% | %.2f / %.2f MiB | %.2f MiB/s | %s", b.label, bar, pct*100, curMiB, totalMiB, rateMiB, etaStr)
	} else {
		line = fmt.Sprintf("\r%s %.2f MiB | %.2f MiB/s | %.1fs", b.label, curMiB, rateMiB, elapsed)
	}

	line += "\x1b[K"
	if done {
		line += "\n"
	}
	_, _ = io.WriteString(b.out, line)
}
