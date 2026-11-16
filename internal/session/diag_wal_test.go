package session

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/Agent-Field/codeaf/internal/cellstore"
)

// DIAGNOSTIC (throwaway branch, never merged): a ring of the recent call-log
// writes in this process, with the goroutine's stack, printed when D3's temp
// removal fails.
type walEvent struct {
	at    time.Time
	op    string
	path  string
	stack string
}

var (
	walRingMu sync.Mutex
	walRing   []walEvent
)

func init() {
	cellstore.WALTrace = func(op, path string) {
		pcs := make([]uintptr, 14)
		n := runtime.Callers(2, pcs)
		frames := runtime.CallersFrames(pcs[:n])
		var b strings.Builder
		for {
			f, more := frames.Next()
			name := f.Function
			if i := strings.LastIndex(name, "/"); i >= 0 {
				name = name[i+1:]
			}
			fmt.Fprintf(&b, "%s:%d<", name, f.Line)
			if !more {
				break
			}
		}
		walRingMu.Lock()
		walRing = append(walRing, walEvent{time.Now(), op, path, b.String()})
		if len(walRing) > 400 {
			walRing = walRing[len(walRing)-400:]
		}
		walRingMu.Unlock()
	}
}

func walRingDump(since time.Time) string {
	walRingMu.Lock()
	defer walRingMu.Unlock()
	var b strings.Builder
	for _, e := range walRing {
		if e.at.Before(since) {
			continue
		}
		fmt.Fprintf(&b, "  WAL %s %s %s\n      %s\n", e.at.Format("15:04:05.000000"), e.op, e.path, e.stack)
	}
	return b.String()
}
