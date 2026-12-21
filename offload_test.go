package offload

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// memStorage keeps uploaded files in memory. fail makes Put fail for remote paths containing the key.
type memStorage struct {
	mu      sync.Mutex
	objects map[string]Digest
	puts    []string
	fail    map[string]error
	block   chan struct{} // when set, Put waits for it or for ctx
}

func newMem() *memStorage { return &memStorage{objects: map[string]Digest{}, fail: map[string]error{}} }

func (m *memStorage) Put(ctx context.Context, _, remotePath string, d Digest) (bool, error) {
	if m.block != nil {
		select {
		case <-m.block:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.puts = append(m.puts, remotePath)
	for key, err := range m.fail {
		if strings.Contains(remotePath, key) {
			return false, err
		}
	}
	if existing, ok := m.objects[remotePath]; ok {
		if existing != d {
			return false, ErrMismatch
		}
		return false, nil
	}
	m.objects[remotePath] = d
	return true, nil
}

func (m *memStorage) has(remotePath string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.objects[remotePath]
	return ok
}

func (m *memStorage) putCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.puts)
}

func write(t *testing.T, path, content string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// age sets the file's modification time d into the past.
func age(t *testing.T, path string, d time.Duration) {
	t.Helper()
	mtime := time.Now().Add(-d)
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

var quiet = slog.New(slog.DiscardHandler)

func TestDigestFile(t *testing.T) {
	path := write(t, filepath.Join(t.TempDir(), "a.txt"), "abc")
	d, err := DigestFile(path)
	if err != nil {
		t.Fatal(err)
	}
	want := Digest{Size: 3, MD5: "900150983cd24fb0d6963f7d28e17f72", SHA256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}
	if d != want {
		t.Fatalf("digest = %+v, want %+v", d, want)
	}
}

func TestRemotePath(t *testing.T) {
	tests := []struct{ remote, want string }{
		{"disk:/backups/x", "disk:/backups/x/a.zip"},
		{"disk:/backups/x/", "disk:/backups/x/a.zip"},
		{"", "a.zip"},
		{"prefix", "prefix/a.zip"},
	}
	for _, tt := range tests {
		if got := (File{Local: "/data/a.zip", Remote: tt.remote}).RemotePath(); got != tt.want {
			t.Errorf("RemotePath(%q) = %q, want %q", tt.remote, got, tt.want)
		}
	}
}

func TestSend(t *testing.T) {
	tests := []struct {
		name         string
		keep         bool
		retain       time.Duration
		age          time.Duration // how old the local file is
		preset       string        // content already stored at the remote path
		missing      bool
		wantErr      error
		wantUploaded bool
		wantLocal    bool
	}{
		{name: "move", wantUploaded: true},
		{name: "copy keeps the local file", keep: true, wantUploaded: true, wantLocal: true},
		{name: "younger than retain stays", retain: time.Hour, age: time.Minute, wantUploaded: true, wantLocal: true},
		{name: "older than retain goes", retain: time.Hour, age: 2 * time.Hour, wantUploaded: true},
		{name: "identical already stored", preset: "data", wantLocal: false},
		{name: "different already stored", preset: "other", wantErr: ErrMismatch, wantLocal: true},
		{name: "local file gone", missing: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			local := filepath.Join(dir, "a.zip")
			if !tt.missing {
				write(t, local, "data")
				age(t, local, tt.age)
			}
			mem := newMem()
			file := File{Local: local, Remote: "disk:/b", Keep: tt.keep, Retain: tt.retain}
			if tt.preset != "" {
				d, err := DigestFile(write(t, filepath.Join(dir, "preset"), tt.preset))
				if err != nil {
					t.Fatal(err)
				}
				mem.objects[file.RemotePath()] = d
			}

			result := Send(context.Background(), mem, file)
			if !errors.Is(result.Err, tt.wantErr) || (tt.wantErr == nil && result.Err != nil) {
				t.Fatalf("err = %v, want %v", result.Err, tt.wantErr)
			}
			if result.Uploaded != tt.wantUploaded {
				t.Errorf("uploaded = %v, want %v", result.Uploaded, tt.wantUploaded)
			}
			if exists(local) != tt.wantLocal {
				t.Errorf("local exists = %v, want %v", exists(local), tt.wantLocal)
			}
		})
	}
}

func TestOffloaderSweepsOnStartAndSkipsUnfinished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		done := write(t, filepath.Join(dir, "a.zip"), "a")
		temp := write(t, filepath.Join(dir, "b.zip.tmp"), "b")
		mem := newMem()
		o := New(Options{
			Storage: mem,
			Sources: []Source{Dir(dir, func(name string) bool { return strings.HasSuffix(name, ".zip") }, "disk:/logs", false)},
			Logger:  quiet,
		})
		o.Start()
		synctest.Wait()
		if err := o.Close(); err != nil {
			t.Fatal(err)
		}

		if !mem.has("disk:/logs/a.zip") || exists(done) {
			t.Error("a finished file must be shipped and removed")
		}
		if mem.has("disk:/logs/b.zip.tmp") || !exists(temp) {
			t.Error("a temporary file must not be touched")
		}
	})
}

func TestOffloaderPeriodicSweepRetriesFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		local := write(t, filepath.Join(dir, "a.zip"), "a")
		mem := newMem()
		mem.fail["a.zip"] = errors.New("network down")
		o := New(Options{
			Storage:    mem,
			Sources:    []Source{Dir(dir, func(string) bool { return true }, "disk:/logs", false)},
			SweepEvery: time.Minute,
			Logger:     quiet,
		})
		o.Start()
		defer func() { _ = o.Close() }()
		synctest.Wait()
		if !exists(local) {
			t.Fatal("a failed file must stay local")
		}

		mem.mu.Lock()
		delete(mem.fail, "a.zip")
		mem.mu.Unlock()
		time.Sleep(time.Minute)
		synctest.Wait()
		if exists(local) || !mem.has("disk:/logs/a.zip") {
			t.Fatal("the next sweep must ship the file")
		}
	})
}

func TestOffloaderGroupStopsAtFirstFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		manifest := write(t, filepath.Join(dir, "day.json"), "m")
		data := write(t, filepath.Join(dir, "day.parquet"), "d")
		mem := newMem()
		mem.fail["day.json"] = errors.New("boom")
		var results []Result
		o := New(Options{Storage: mem, Logger: quiet, OnResult: func(r Result) { results = append(results, r) }})
		o.Start()
		o.Enqueue(File{Local: manifest, Remote: "disk:/m", Keep: true}, File{Local: data, Remote: "disk:/d"})
		synctest.Wait()
		if err := o.Close(); err != nil {
			t.Fatal(err)
		}

		if mem.has("disk:/d/day.parquet") || !exists(data) {
			t.Error("data must wait while its manifest fails")
		}
		if len(results) != 1 || results[0].Err == nil {
			t.Errorf("results = %+v, want one failure", results)
		}
	})
}

func TestOffloaderEnqueueDeduplicates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local := write(t, filepath.Join(t.TempDir(), "a.zip"), "a")
		mem := newMem()
		mem.block = make(chan struct{})
		o := New(Options{Storage: mem, Logger: quiet})
		file := File{Local: local, Remote: "disk:/x"}
		o.Enqueue(file)
		o.Enqueue(file)
		if got := o.Pending(); got != 1 {
			t.Fatalf("pending = %d, want 1", got)
		}
		o.Start()
		close(mem.block)
		synctest.Wait()
		if err := o.Close(); err != nil {
			t.Fatal(err)
		}
		if got := mem.putCount(); got != 1 {
			t.Fatalf("puts = %d, want 1", got)
		}
		if o.Pending() != 0 {
			t.Fatal("queue must be empty")
		}
	})
}

func TestOffloaderCloseAbortsUpload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local := write(t, filepath.Join(t.TempDir(), "a.zip"), "a")
		mem := newMem()
		mem.block = make(chan struct{}) // never released
		o := New(Options{Storage: mem, Logger: quiet})
		o.Start()
		o.Enqueue(File{Local: local, Remote: "disk:/x"})
		synctest.Wait()
		if err := o.Close(); err != nil {
			t.Fatal(err)
		}
		if !exists(local) {
			t.Fatal("an aborted upload must leave the file local")
		}
	})
}

func TestDirMissing(t *testing.T) {
	groups, err := Dir(filepath.Join(t.TempDir(), "nope"), func(string) bool { return true }, "r", false)()
	if err != nil || len(groups) != 0 {
		t.Fatalf("groups = %v, err = %v; want empty", groups, err)
	}
}

func TestOffloaderRetainsThenExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		local := write(t, filepath.Join(dir, "day.parquet"), "d")
		age(t, local, 0) // modification time on the test clock
		manifest := write(t, filepath.Join(dir, "day.json"), "m")
		mem := newMem()
		day := Group{{Local: manifest, Remote: "disk:/m", Keep: true}, {Local: local, Remote: "disk:/d", Retain: time.Hour}}
		o := New(Options{
			Storage:    mem,
			Sources:    []Source{func() ([]Group, error) { return []Group{day}, nil }},
			SweepEvery: 10 * time.Minute,
			Logger:     quiet,
		})
		o.Start()
		defer func() { _ = o.Close() }()
		synctest.Wait()
		if !mem.has("disk:/d/day.parquet") || !exists(local) || !exists(manifest) {
			t.Fatal("a file within its retention must be shipped and stay local")
		}

		time.Sleep(30 * time.Minute) // three sweeps list the same day again
		synctest.Wait()
		if got := mem.putCount(); got != 2 {
			t.Fatalf("puts = %d, want 2: a shipped kept file must not be shipped again", got)
		}
		if !exists(local) {
			t.Fatal("the file must stay until its retention ends")
		}

		time.Sleep(40 * time.Minute) // past one hour since the file was written
		synctest.Wait()
		if exists(local) {
			t.Fatal("the file must be deleted once its retention ends")
		}
		if !exists(manifest) {
			t.Fatal("a Keep file must never be deleted")
		}
		if got := mem.putCount(); got != 2 {
			t.Fatalf("puts = %d, want 2", got)
		}
	})
}

func TestOffloaderRetainAfterRestartChecksOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local := write(t, filepath.Join(t.TempDir(), "day.parquet"), "d")
		age(t, local, 0) // modification time on the test clock
		mem := newMem()
		file := File{Local: local, Remote: "disk:/d", Retain: time.Hour}
		for range 2 { // two process lifetimes
			o := New(Options{Storage: mem, Sources: []Source{func() ([]Group, error) { return []Group{{file}}, nil }}, Logger: quiet})
			o.Start()
			synctest.Wait()
			if err := o.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if got := mem.putCount(); got != 2 {
			t.Fatalf("puts = %d, want one check per process", got)
		}
		if !exists(local) {
			t.Fatal("the file must stay within its retention")
		}
	})
}
