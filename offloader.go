package offload

import (
	"context"
	"errors"
	"io/fs"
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
//
// A shipped file that stays local (Keep, or younger than Retain) is remembered, so sweeps that list it
// again do not ship it again; each sweep deletes the remembered files that have reached Retain.
// The memory is per process: after a restart such a file is checked against the storage once more
// (an identical stored copy is not uploaded again).
type Offloader struct {
	opts   Options
	log    *slog.Logger
	wake   chan struct{}
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	queue   []Group
	queued  map[string]bool // local paths in the queue or being shipped
	shipped map[string]File // shipped files still kept locally, by local path
}

func New(opts Options) *Offloader {
	if opts.SweepEvery <= 0 {
		opts.SweepEvery = DefaultSweepEvery
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Offloader{opts: opts, log: log, wake: make(chan struct{}, 1), queued: map[string]bool{}, shipped: map[string]File{}}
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

// Enqueue adds a group to the queue. Files already queued, or shipped and still kept, are skipped. It never blocks.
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
	o.mu.Lock()
	defer o.mu.Unlock()
	group = slices.DeleteFunc(slices.Clone(group), func(file File) bool {
		_, done := o.shipped[file.Local]
		return done
	})
	if len(group) == 0 {
		return false
	}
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
	o.expire(time.Now())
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
		o.remember(file)
		o.log.Info("offload_shipped",
			"file", file.Local, "remote", file.RemotePath(), "bytes", result.Bytes,
			"uploaded", result.Uploaded, "kept", file.Keep, "retain", file.Retain.String(), "duration", result.Duration.Round(time.Millisecond).String())
	}
}

// remember keeps a shipped file that is still local, so sweeps do not ship it again.
func (o *Offloader) remember(file File) {
	if !file.Keep && file.Retain <= 0 {
		return
	}
	if _, err := os.Stat(file.Local); err != nil {
		return
	}
	o.mu.Lock()
	o.shipped[file.Local] = file
	o.mu.Unlock()
}

// expire deletes the remembered files that have reached their Retain and forgets the ones gone.
func (o *Offloader) expire(now time.Time) {
	o.mu.Lock()
	files := make([]File, 0, len(o.shipped))
	for _, file := range o.shipped {
		if !file.Keep {
			files = append(files, file)
		}
	}
	o.mu.Unlock()

	for _, file := range files {
		due, err := file.due(now)
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			o.log.Error("offload_expire_failed", "file", file.Local, "error", err)
			continue
		case !due:
			continue
		default:
			if err := os.Remove(file.Local); err != nil && !errors.Is(err, fs.ErrNotExist) {
				o.log.Error("offload_expire_failed", "file", file.Local, "error", err)
				continue
			}
			o.log.Info("offload_expired", "file", file.Local, "retain", file.Retain.String())
		}
		o.mu.Lock()
		delete(o.shipped, file.Local)
		o.mu.Unlock()
	}
}
