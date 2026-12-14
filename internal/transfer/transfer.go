// Package transfer watches a file body while it is sent: it logs the progress of long uploads
// and aborts an upload that stopped moving.
package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// ErrStalled: no bytes went out for Options.StallAfter while the body was still being sent.
var ErrStalled = errors.New("upload stalled")

type Options struct {
	Name          string        // what is sent, for logs and errors
	Size          int64         // total bytes of the body
	ProgressEvery time.Duration // log the progress this often; zero: never
	StallAfter    time.Duration // abort when nothing moves this long; zero: never
	Logger        *slog.Logger
}

// tick is how often the watcher looks at the counter.
const tick = time.Second

// Send runs send with body wrapped in a counter. While it runs, the progress is logged every
// ProgressEvery, and the ctx given to send is cancelled with ErrStalled when no bytes moved for
// StallAfter. Waiting for the answer after the whole body is out is not a stall.
// A failed send is reported with how far it got.
func Send(ctx context.Context, body io.ReadSeeker, opt Options, send func(ctx context.Context, body io.ReadSeeker) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	counter := &countingReader{r: body}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { watch(counter, opt, done, cancel) })

	err := send(ctx, counter)
	close(done)
	wg.Wait()

	if err == nil {
		return nil
	}
	if errors.Is(context.Cause(ctx), ErrStalled) {
		err = fmt.Errorf("%w: %w", ErrStalled, err)
	}
	return fmt.Errorf("upload aborted at %s: %w", progress(counter.n.Load(), opt.Size), err)
}

func watch(counter *countingReader, opt Options, done <-chan struct{}, cancel context.CancelCauseFunc) {
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	start := time.Now()
	lastMove, lastSent := start, int64(0)
	lastLog, loggedSent := start, int64(0)
	for {
		select {
		case <-done:
			return
		case now := <-ticker.C:
			sent := counter.n.Load()
			if sent != lastSent {
				lastMove, lastSent = now, sent
			}
			if opt.StallAfter > 0 && sent < opt.Size && now.Sub(lastMove) >= opt.StallAfter {
				cancel(ErrStalled)
				return
			}
			if opt.ProgressEvery > 0 && now.Sub(lastLog) >= opt.ProgressEvery {
				rate := float64(sent-loggedSent) / now.Sub(lastLog).Seconds()
				opt.Logger.Info("upload_progress", "name", opt.Name, "sent", progress(sent, opt.Size), "rate", formatBytes(int64(rate))+"/s", "elapsed", now.Sub(start).Round(time.Second).String())
				lastLog, loggedSent = now, sent
			}
		}
	}
}

// countingReader counts the bytes read. A seek (an SDK rereading the body to hash it) moves the count too.
type countingReader struct {
	r io.ReadSeeker
	n atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(int64(n))
	return n, err
}

func (c *countingReader) Seek(offset int64, whence int) (int64, error) {
	pos, err := c.r.Seek(offset, whence)
	if err == nil {
		c.n.Store(pos)
	}
	return pos, err
}

func progress(sent, size int64) string {
	percent := int64(100)
	if size > 0 {
		percent = sent * 100 / size
	}
	return fmt.Sprintf("%s of %s (%d%%)", formatBytes(sent), formatBytes(size), percent)
}

func formatBytes(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1fGB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1fMB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1fKB", float64(n)/(1<<10))
	default:
		return fmt.Sprintf("%dB", n)
	}
}
