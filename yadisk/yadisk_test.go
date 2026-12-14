package yadisk

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vslav-dev/offload"
)

// fakeDisk is a Yandex.Disk with an OAuth endpoint, folders, files and upload links.
type fakeDisk struct {
	t   *testing.T
	srv *httptest.Server

	mu       sync.Mutex
	folders  map[string]bool
	files    map[string][]byte
	pending  map[string]int // file -> stats left before it shows up (async processing after 202)
	access   string
	refresh  string // the only accepted refresh token
	rotate   bool   // the token endpoint hands out a new refresh token every time
	tokens   int    // token exchanges done
	failPuts int    // upload PUTs that answer 503 before succeeding
	corrupt  bool   // store the uploaded bytes damaged
	accepted bool   // answer 202 to uploads and hide the file for a few stats
	full     bool   // answer 507 to uploads
	links    int    // upload links handed out
	deletes  []string
}

func newFakeDisk(t *testing.T) *fakeDisk {
	t.Helper()
	d := &fakeDisk{t: t, folders: map[string]bool{"disk:": true}, files: map[string][]byte{}, pending: map[string]int{}, access: "access-1", refresh: "good-refresh"}
	d.srv = httptest.NewServer(http.HandlerFunc(d.serve))
	t.Cleanup(d.srv.Close)
	return d
}

func (d *fakeDisk) client(t *testing.T) *Client {
	t.Helper()
	c, err := New(Config{
		ClientID: "cid", ClientSecret: "secret", RefreshToken: "good-refresh",
		APIURL: d.srv.URL + "/v1/disk", TokenURL: d.srv.URL + "/token",
		VerifyTimeout: time.Minute,
		Logger:        slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	c.pause = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
	return c
}

func apiErr(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "description": code})
}

func hexSum(data []byte) (string, string) {
	m := md5.Sum(data)
	s := sha256.Sum256(data)
	return hex.EncodeToString(m[:]), hex.EncodeToString(s[:])
}

func (d *fakeDisk) serve(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if r.URL.Path == "/token" {
		_ = r.ParseForm()
		if r.Form.Get("client_id") != "cid" || r.Form.Get("client_secret") != "secret" || r.Form.Get("refresh_token") != d.refresh {
			apiErr(w, http.StatusBadRequest, "invalid_grant")
			return
		}
		d.tokens++
		d.access = fmt.Sprintf("access-%d", d.tokens)
		payload := map[string]string{"access_token": d.access}
		if d.rotate {
			d.refresh = fmt.Sprintf("refresh-%d", d.tokens)
			payload["refresh_token"] = d.refresh
		}
		_ = json.NewEncoder(w).Encode(payload)
		return
	}

	if target, ok := strings.CutPrefix(r.URL.Path, "/upload/"); ok {
		body, _ := io.ReadAll(r.Body)
		switch {
		case d.full:
			apiErr(w, http.StatusInsufficientStorage, "DiskInsufficientStorageError")
		case d.failPuts > 0:
			d.failPuts--
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			if int64(len(body)) != r.ContentLength {
				d.t.Errorf("upload body %d bytes, content-length %d", len(body), r.ContentLength)
			}
			if d.corrupt {
				body = append([]byte("x"), body[1:]...)
			}
			d.files[target] = body
			if d.accepted {
				d.pending[target] = 2
				w.WriteHeader(http.StatusAccepted)
				return
			}
			w.WriteHeader(http.StatusCreated)
		}
		return
	}

	if r.Header.Get("Authorization") != "OAuth "+d.access {
		apiErr(w, http.StatusUnauthorized, "UnauthorizedError")
		return
	}
	p := r.URL.Query().Get("path")
	switch {
	case r.URL.Path == "/v1/disk/resources" && r.Method == http.MethodGet:
		if d.folders[p] {
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "dir"})
			return
		}
		body, ok := d.files[p]
		if left := d.pending[p]; ok && left > 0 {
			d.pending[p] = left - 1
			ok = false
		}
		if !ok {
			apiErr(w, http.StatusNotFound, "DiskNotFoundError")
			return
		}
		m, s := hexSum(body)
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "file", "size": len(body), "md5": m, "sha256": s})
	case r.URL.Path == "/v1/disk/resources" && r.Method == http.MethodPut:
		switch {
		case d.folders[p]:
			apiErr(w, http.StatusConflict, "DiskPathPointsToExistentDirectoryError")
		case !d.folders[path.Dir(p)]:
			apiErr(w, http.StatusConflict, "DiskPathDoesntExistsError")
		default:
			d.folders[p] = true
			w.WriteHeader(http.StatusCreated)
		}
	case r.URL.Path == "/v1/disk/resources" && r.Method == http.MethodDelete:
		delete(d.files, p)
		d.deletes = append(d.deletes, p)
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Path == "/v1/disk/resources/upload":
		if _, ok := d.files[p]; ok {
			apiErr(w, http.StatusConflict, "DiskResourceAlreadyExistsError")
			return
		}
		if !d.folders[path.Dir(p)] {
			apiErr(w, http.StatusConflict, "DiskPathDoesntExistsError")
			return
		}
		d.links++
		_ = json.NewEncoder(w).Encode(map[string]string{"href": d.srv.URL + "/upload/" + p, "method": "PUT"})
	default:
		d.t.Errorf("unexpected %s %s", r.Method, r.URL)
		w.WriteHeader(http.StatusNotImplemented)
	}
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

const remote = "disk:/backups/sub/a.zip"

func TestPutUploadsIntoNewFolders(t *testing.T) {
	disk := newFakeDisk(t)
	local, digest := localFile(t, "payload")

	uploaded, err := disk.client(t).Put(context.Background(), local, remote, digest)
	if err != nil || !uploaded {
		t.Fatalf("Put = %v, %v; want uploaded", uploaded, err)
	}
	if string(disk.files[remote]) != "payload" {
		t.Fatalf("stored %q", disk.files[remote])
	}
	if !disk.folders["disk:/backups"] || !disk.folders["disk:/backups/sub"] {
		t.Fatal("parent folders must be created")
	}
}

func TestPutExisting(t *testing.T) {
	tests := []struct {
		name    string
		stored  string
		wantErr error
	}{
		{name: "identical counts as done", stored: "payload"},
		{name: "different is a mismatch and stays", stored: "other", wantErr: offload.ErrMismatch},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			disk := newFakeDisk(t)
			disk.files[remote] = []byte(tt.stored)
			local, digest := localFile(t, "payload")

			uploaded, err := disk.client(t).Put(context.Background(), local, remote, digest)
			if uploaded || !errors.Is(err, tt.wantErr) || (tt.wantErr == nil && err != nil) {
				t.Fatalf("Put = %v, %v; want not uploaded, %v", uploaded, err, tt.wantErr)
			}
			if string(disk.files[remote]) != tt.stored || disk.links != 0 {
				t.Fatal("an existing file must never be overwritten")
			}
		})
	}
}

func TestPutRetriesWithFreshLinks(t *testing.T) {
	disk := newFakeDisk(t)
	disk.failPuts = 2
	local, digest := localFile(t, "payload")

	if _, err := disk.client(t).Put(context.Background(), local, remote, digest); err != nil {
		t.Fatal(err)
	}
	if disk.links != 3 {
		t.Fatalf("links = %d, want a fresh one per attempt (3)", disk.links)
	}
}

// stallingTransport makes the first upload PUT read a few bytes and then hang until it is cancelled.
type stallingTransport struct {
	mu      sync.Mutex
	stalled bool
}

func (s *stallingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	s.mu.Lock()
	stall := req.Method == http.MethodPut && strings.Contains(req.URL.Path, "/upload/") && !s.stalled
	if stall {
		s.stalled = true
	}
	s.mu.Unlock()
	if !stall {
		return http.DefaultTransport.RoundTrip(req)
	}
	_, _ = io.CopyN(io.Discard, req.Body, 3)
	<-req.Context().Done()
	return nil, req.Context().Err()
}

func TestPutRetriesAStalledUpload(t *testing.T) {
	disk := newFakeDisk(t)
	local, digest := localFile(t, "payload")
	c := disk.client(t)
	c.http = &http.Client{Transport: &stallingTransport{}}
	c.cfg.StallTimeout = time.Second

	if _, err := c.Put(context.Background(), local, remote, digest); err != nil {
		t.Fatal(err)
	}
	if disk.links != 2 {
		t.Fatalf("links = %d, want 2 (the stalled attempt and the retry)", disk.links)
	}
}

func TestPutWaitsForAsyncProcessing(t *testing.T) {
	disk := newFakeDisk(t)
	disk.accepted = true
	local, digest := localFile(t, "payload")

	if _, err := disk.client(t).Put(context.Background(), local, remote, digest); err != nil {
		t.Fatal(err)
	}
}

func TestPutCorruptedUploadIsDeleted(t *testing.T) {
	disk := newFakeDisk(t)
	disk.corrupt = true
	local, digest := localFile(t, "payload")

	_, err := disk.client(t).Put(context.Background(), local, remote, digest)
	if !errors.Is(err, offload.ErrMismatch) {
		t.Fatalf("err = %v, want ErrMismatch", err)
	}
	if _, ok := disk.files[remote]; ok || len(disk.deletes) != 1 {
		t.Fatal("the bad copy must be deleted")
	}
}

func TestPutDiskFullIsNotRetried(t *testing.T) {
	disk := newFakeDisk(t)
	disk.full = true
	local, digest := localFile(t, "payload")

	_, err := disk.client(t).Put(context.Background(), local, remote, digest)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusInsufficientStorage {
		t.Fatalf("err = %v, want 507", err)
	}
	if disk.links != 1 {
		t.Fatalf("links = %d, want 1 (no retries)", disk.links)
	}
}

func TestTokenRefreshAfterRejection(t *testing.T) {
	disk := newFakeDisk(t)
	disk.rotate = true
	c := disk.client(t)
	local, digest := localFile(t, "payload")
	if _, err := c.Put(context.Background(), local, remote, digest); err != nil {
		t.Fatal(err)
	}

	disk.mu.Lock()
	disk.access = "revoked-elsewhere"
	disk.mu.Unlock()
	if _, err := c.Put(context.Background(), local, "disk:/backups/sub/b.zip", digest); err != nil {
		t.Fatalf("Put after the access token was revoked: %v", err)
	}
	if disk.tokens != 2 {
		t.Fatalf("token exchanges = %d, want 2 (one rotated refresh used)", disk.tokens)
	}
}

func TestBadRefreshTokenIsPermanent(t *testing.T) {
	disk := newFakeDisk(t)
	disk.refresh = "something-else"
	local, digest := localFile(t, "payload")

	_, err := disk.client(t).Put(context.Background(), local, remote, digest)
	var authErr *authError
	if !errors.As(err, &authErr) {
		t.Fatalf("err = %v, want an authorization error", err)
	}
}

func TestPath(t *testing.T) {
	tests := []struct{ in, want string }{
		{"backups/x", "disk:/backups/x"},
		{"/backups/x/", "disk:/backups/x"},
		{"disk:/backups/x/", "disk:/backups/x"},
		{"app:/x", "app:/x"},
	}
	for _, tt := range tests {
		if got := Path(tt.in); got != tt.want {
			t.Errorf("Path(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestNewRequiresCredentials(t *testing.T) {
	if _, err := New(Config{ClientID: "a", ClientSecret: "b"}); err == nil {
		t.Fatal("a missing refresh token must be an error")
	}
}
