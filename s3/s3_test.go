package s3

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/vslav-dev/offload"
)

// fakeS3 is a path-style bucket that checks Content-MD5 like real S3 does.
type fakeS3 struct {
	mu      sync.Mutex
	objects map[string][]byte
	corrupt bool // store damaged bytes while answering success (a broken storage)
	puts    int
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := strings.TrimPrefix(r.URL.Path, "/bucket/")
	switch r.Method {
	case http.MethodHead:
		body, ok := f.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		sum := md5.Sum(body)
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
		w.WriteHeader(http.StatusOK)
	case http.MethodPut:
		f.puts++
		body, _ := io.ReadAll(r.Body)
		sum := md5.Sum(body)
		if r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(sum[:]) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `<Error><Code>BadDigest</Code></Error>`)
			return
		}
		if f.corrupt {
			body = append([]byte("x"), body[1:]...)
		}
		f.objects[key] = body
		w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNotImplemented)
	}
}

func newClient(t *testing.T) (*Client, *fakeS3) {
	t.Helper()
	fake := &fakeS3{objects: map[string][]byte{}}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	c, err := New(Config{Region: "us-east-1", Bucket: "bucket", Endpoint: srv.URL, ForcePathStyle: true, AccessKeyID: "id", SecretAccessKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	return c, fake
}

func localFile(t *testing.T, content string) (string, offload.Digest) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "a.zip")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := offload.DigestFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return p, d
}

func TestPut(t *testing.T) {
	tests := []struct {
		name         string
		stored       string
		corrupt      bool
		wantUploaded bool
		wantErr      error
		wantPuts     int
	}{
		{name: "uploads", wantUploaded: true, wantPuts: 1},
		{name: "identical already stored", stored: "payload"},
		{name: "different already stored", stored: "other", wantErr: offload.ErrMismatch},
		{name: "stored copy fails the check", corrupt: true, wantUploaded: true, wantErr: offload.ErrMismatch, wantPuts: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, fake := newClient(t)
			fake.corrupt = tt.corrupt
			if tt.stored != "" {
				fake.objects["backups/a.zip"] = []byte(tt.stored)
			}
			local, digest := localFile(t, "payload")

			uploaded, err := c.Put(context.Background(), local, "/backups/a.zip", digest)
			if uploaded != tt.wantUploaded || !errors.Is(err, tt.wantErr) || (tt.wantErr == nil && err != nil) {
				t.Fatalf("Put = %v, %v; want %v, %v", uploaded, err, tt.wantUploaded, tt.wantErr)
			}
			if fake.puts != tt.wantPuts {
				t.Fatalf("puts = %d, want %d", fake.puts, tt.wantPuts)
			}
		})
	}
}

func TestKey(t *testing.T) {
	if got := Key("/a/b.zip"); got != "a/b.zip" {
		t.Fatalf("Key = %q", got)
	}
	if got := Key("b.zip"); got != "b.zip" {
		t.Fatalf("Key = %q", got)
	}
}
