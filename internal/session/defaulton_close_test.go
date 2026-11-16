package session

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Agent-Field/codeaf/internal/cell"
	"github.com/Agent-Field/codeaf/internal/cell/celltest"
	"github.com/Agent-Field/codeaf/internal/cellstore"
	"github.com/Agent-Field/codeaf/internal/executor"
	"github.com/Agent-Field/codeaf/internal/guard"
)

type closingCapture struct {
	start, release chan struct{}
	once           sync.Once
}

func (s *closingCapture) Seal(ctx context.Context, _ cell.Cell, _ cellstore.TurnInfo) (cellstore.Sealed, error) {
	s.once.Do(func() { close(s.start) })
	select {
	case <-s.release:
		return cellstore.Sealed{}, nil
	case <-ctx.Done():
		return cellstore.Sealed{}, ctx.Err()
	}
}

type closingSeat struct {
	executor.Seat
	entered chan struct{}
	once    sync.Once
}

func (s *closingSeat) Settle(ctx context.Context) { executor.Settle(ctx, s.Seat) }

func (s *closingSeat) Drain(ctx context.Context) error {
	s.once.Do(func() { close(s.entered) })
	return executor.Drain(ctx, s.Seat)
}

// D3 requires process exit to wait for the capture whose command result was
// already returned. The real agent close must reach the same pending recorder.
func TestD3AgentCloseWaitsForTheReturnedCommandsCapture(t *testing.T) { d3Body(t) }

// DIAGNOSTIC COPIES (throwaway branch, never merged): the same body, adjacent in
// sort order, so every shard runs one beside the real test.
func TestD3AgentCloseWaitsForTheReturnedCommandsCaptureDiagMany(t *testing.T) {
	for i := 0; i < 40; i++ {
		t.Run(fmt.Sprintf("n%02d", i), func(t *testing.T) { d3Body(t) })
	}
}
func TestD3AgentCloseWaitsForTheReturnedCommandsCaptureDiag1(t *testing.T) { d3Body(t) }
func TestD3AgentCloseWaitsForTheReturnedCommandsCaptureDiag2(t *testing.T) { d3Body(t) }
func TestD3AgentCloseWaitsForTheReturnedCommandsCaptureDiag3(t *testing.T) { d3Body(t) }
func TestD3AgentCloseWaitsForTheReturnedCommandsCaptureDiag4(t *testing.T) { d3Body(t) }

// d3Diag registers, before the first TempDir, a cleanup that runs AFTER the
// TempDir removal. When that removal failed it reports what is left behind.
func d3Diag(t *testing.T) (beforeRemove *time.Time) {
	bt := new(time.Time)
	var base string
	t.Cleanup(func() {
		if !t.Failed() || base == "" {
			return
		}
		var b strings.Builder
		fmt.Fprintf(&b, "D3DIAG %s failed; base=%s beforeRemove=%s now=%s\n", t.Name(), base, bt.Format(time.RFC3339Nano), time.Now().Format(time.RFC3339Nano))
		filepath.WalkDir(base, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				fmt.Fprintf(&b, "  walk %s: %v\n", p, err)
				return nil
			}
			info, ierr := d.Info()
			if ierr != nil {
				return nil
			}
			late := ""
			if info.ModTime().After(*bt) {
				late = " AFTER-BEFORE-REMOVE"
			}
			fmt.Fprintf(&b, "  %s %s %d %s%s\n", info.Mode(), strings.TrimPrefix(p, base), info.Size(), info.ModTime().Format(time.RFC3339Nano), late)
			return nil
		})
		if fds, err := os.ReadDir("/proc/self/fd"); err == nil {
			for _, fd := range fds {
				target, _ := os.Readlink("/proc/self/fd/" + fd.Name())
				if strings.Contains(target, "TestD3") || strings.Contains(target, "codeaf-session-test-home") {
					fmt.Fprintf(&b, "  fd %s -> %s\n", fd.Name(), target)
				}
			}
		}
		fmt.Fprintf(&b, "OWN CELL %s\nWAL EVENTS FROM THE LAST 3s:\n%s", d3DiagCellID, walRingDump(time.Now().Add(-3*time.Second)))
		buf := make([]byte, 4<<20)
		n := runtime.Stack(buf, true)
		fmt.Fprintf(&b, "STACKS:\n%s\n", buf[:n])
		fmt.Fprint(os.Stderr, b.String())
	})
	t.Cleanup(func() {})
	// the base is set by the caller once CODEAF_HOME exists
	d3DiagBase = func(dir string) { base = filepath.Dir(dir) }
	return bt
}

var d3DiagBase func(string)
var d3DiagCellID string

func d3Body(t *testing.T) {
	beforeRemove := d3Diag(t)
	ctx, cancel := context.WithTimeout(t.Context(), executor.DrainWithin)
	defer cancel()
	celltest.Available(t)
	home := t.TempDir()
	d3DiagBase(home)
	t.Setenv("CODEAF_HOME", home)
	t.Cleanup(func() { *beforeRemove = time.Now() })
	c, err := cell.CreateIn(t.TempDir(), cell.Options{Class: cell.HostBound})
	must(t, err)
	d3DiagCellID = c.ID
	store := &closingCapture{start: make(chan struct{}), release: make(chan struct{})}
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(store.release) }) })
	seat, err := cellstore.SeatOver(executor.HostBound, c, t.TempDir(), nil, nil,
		func(cellstore.Engine) cellstore.Store { return store }, cellstore.WithPipeline())
	must(t, err)
	closing := &closingSeat{Seat: seat, entered: make(chan struct{})}
	agent, _ := newTestAgent(t, &scriptedCompleter{}, func(cfg *Config) {
		cfg.Place = Place{Dir: c.Root, Workspace: cfg.Workspace}
		cfg.SessionFile = cfg.Place.Transcript()
		cfg.Seat = closing
	})
	events, err := agent.SubmitBash(t.Context(), "!printf saved")
	must(t, err)
	collect(t, events)
	select {
	case <-store.start:
	case <-ctx.Done():
		t.Fatal("capture never started")
	}
	done := make(chan error, 1)
	guard.Go("test closing chat", func() { done <- agent.Close() })
	select {
	case <-closing.entered:
	case err := <-done:
		t.Fatalf("close skipped pending capture: %v", err)
	case <-ctx.Done():
		t.Fatal("close never reached capture")
	}
	select {
	case err := <-done:
		t.Fatalf("close answered before capture finished: %v", err)
	default:
	}
	release.Do(func() { close(store.release) })
	must(t, <-done)
}
