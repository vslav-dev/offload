package offload

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// DefaultSweepEvery is how often an Offloader sweeps its sources when Options.SweepEvery is zero.
const DefaultSweepEvery = 10 * time.Minute

// Group is files shipped in order; the first failure stops the rest of the group until the next try.
// Use it when a later file must never reach the storage without an earlier one (a manifest before its data).
type Group []File

// Source lists the groups that are ready to ship. Offloader calls it on start and on every sweep.
type Source func() ([]Group, error)

// Dir is a Source of every regular file directly in dir whose name match accepts, one file per group,
// oldest name first. A missing dir is empty. match must reject files still being written (temporary names).
func Dir(dir string, match func(name string) bool, remote string, keep bool) Source {
	return func() ([]Group, error) {
		entries, err := os.ReadDir(dir)
		if os.IsNotExist(err) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		var groups []Group
		for _, entry := range entries {
			if entry.Type().IsRegular() && match(entry.Name()) {
				groups = append(groups, Group{{Local: filepath.Join(dir, entry.Name()), Remote: remote, Keep: keep}})
			}
		}
		return groups, nil
	}
}

// Options configure an Offloader.
type Options struct {
	Storage    Storage
	Sources    []Source
	SweepEvery time.Duration // zero: DefaultSweepEvery
	Logger     *slog.Logger  // nil: slog.Default()
	OnResult   func(Result)  // optional, called after every file (metrics); must not block
}

// Offloader ships files one at a time in the background: the ones handed to Enqueue, and the ones
// its sources list on start and on every sweep. A file that fails stays local and is retried by the next sweep.
type Offloader struct {
	opts   Options
	log    *slog.Logger
	wake   chan struct{}
	cancel context.CancelFunc
	done   chan struct{}

	mu     sync.Mutex
	queue  []Group
	queued map[string]bool // local paths in the queue or being shipped
}

func New(opts Options) *Offloader {
	if opts.SweepEvery <= 0 {
		opts.SweepEvery = DefaultSweepEvery
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Offloader{opts: opts, log: log, wake: make(chan struct{}, 1), queued: map[string]bool{}}
}

// Start runs the worker until Close. It sweeps the sources right away.
func (o *Offloader) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	o.cancel = cancel
	o.done = make(chan struct{})
	go o.run(ctx)
}

// Close stops the worker and waits for it. An upload in flight is aborted; its file stays local
// and is picked up by the sweep on the next start.
func (o *Offloader) Close() error {
	if o.cancel == nil {
		return nil
	}
	o.cancel()
	<-o.done
	return nil
}

// Enqueue adds a group to the queue. Files already queued are skipped. It never blocks.
func (o *Offloader) Enqueue(group ...File) {
	if o.add(group) {
		select {
		case o.wake <- struct{}{}:
		default:
		}
	}
}

// Pending is the number of groups waiting or being shipped.
func (o *Offloader) Pending() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.queue)
}

func (o *Offloader) add(group Group) bool {
	if len(group) == 0 {
		return false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, file := range group {
		if o.queued[file.Local] {
			return false
		}
	}
	for _, file := range group {
		o.queued[file.Local] = true
	}
	o.queue = append(o.queue, group)
	return true
}

func (o *Offloader) run(ctx context.Context) {
	defer close(o.done)
	ticker := time.NewTicker(o.opts.SweepEvery)
	defer ticker.Stop()

	o.sweep()
	for {
		o.drain(ctx)
		select {
		case <-ctx.Done():
			return
		case <-o.wake:
		case <-ticker.C:
			o.sweep()
		}
	}
}

func (o *Offloader) sweep() {
	for _, source := range o.opts.Sources {
		groups, err := source()
		if err != nil {
			o.log.Error("offload_sweep_failed", "error", err)
		}
		for _, group := range groups {
			o.add(group)
		}
	}
}

// drain ships the queue until it is empty or ctx is cancelled.
func (o *Offloader) drain(ctx context.Context) {
	for ctx.Err() == nil {
		o.mu.Lock()
		if len(o.queue) == 0 {
			o.mu.Unlock()
			return
		}
		group := o.queue[0]
		o.mu.Unlock()

		o.ship(ctx, group)

		o.mu.Lock()
		o.queue = slices.Delete(o.queue, 0, 1)
		for _, file := range group {
			delete(o.queued, file.Local)
		}
		o.mu.Unlock()
	}
}

func (o *Offloader) ship(ctx context.Context, group Group) {
	for _, file := range group {
		result := Send(ctx, o.opts.Storage, file)
		if o.opts.OnResult != nil {
			o.opts.OnResult(result)
		}
		if result.Err != nil {
			if ctx.Err() == nil {
				o.log.Error("offload_failed", "file", file.Local, "remote", file.RemotePath(), "error", result.Err)
			}
			return
		}
		o.log.Info("offload_shipped",
			"file", file.Local, "remote", file.RemotePath(), "bytes", result.Bytes,
			"uploaded", result.Uploaded, "kept", file.Keep, "duration", result.Duration.Round(time.Millisecond).String())
	}
}
