// Package yadisk is an offload.Storage on Yandex.Disk (REST API, OAuth).
//
// Authorization is an OAuth app (client id and secret) plus a refresh token issued once by hand.
// The access token is obtained from them on the first request and again whenever the API rejects it;
// it lives only in memory, so the same credentials can be used by any number of processes and servers.
package yadisk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vslav-dev/offload"
	"github.com/vslav-dev/offload/internal/transfer"
)

const (
	DefaultAPIURL   = "https://cloud-api.yandex.net/v1/disk"
	DefaultTokenURL = "https://oauth.yandex.ru/token"
)

// Config of a Client. ClientID, ClientSecret and RefreshToken are required.
type Config struct {
	ClientID     string
	ClientSecret string
	RefreshToken string

	APIURL        string        // empty: DefaultAPIURL
	TokenURL      string        // empty: DefaultTokenURL
	HTTPClient    *http.Client  // empty: a client without an overall timeout (uploads can be long)
	CallTimeout   time.Duration // one API call (not an upload); zero: 1 min
	UploadTimeout time.Duration // one upload attempt; zero: 1 h
	StallTimeout  time.Duration // abort an upload attempt (and retry) when no bytes went out this long; zero: 2 min
	ProgressEvery time.Duration // log the progress of an upload this often; zero: 1 min
	VerifyTimeout time.Duration // waiting for an uploaded file to appear with its hashes; zero: 5 min
	Attempts      int           // per operation, for transient failures; zero: 6
	Logger        *slog.Logger  // nil: slog.Default()
}

// Client talks to Yandex.Disk. It is safe for concurrent use.
type Client struct {
	cfg  Config
	http *http.Client
	log  *slog.Logger

	pause func(ctx context.Context, d time.Duration) error // swapped in tests

	mu      sync.Mutex
	access  string
	refresh string // the latest refresh token; the configured one is the fallback

	folders sync.Map // folders known to exist
}

func New(cfg Config) (*Client, error) {
	if cfg.ClientID == "" || cfg.ClientSecret == "" || cfg.RefreshToken == "" {
		return nil, errors.New("yadisk: client id, client secret and refresh token are required")
	}
	if cfg.APIURL == "" {
		cfg.APIURL = DefaultAPIURL
	}
	if cfg.TokenURL == "" {
		cfg.TokenURL = DefaultTokenURL
	}
	if cfg.CallTimeout <= 0 {
		cfg.CallTimeout = time.Minute
	}
	if cfg.UploadTimeout <= 0 {
		cfg.UploadTimeout = time.Hour
	}
	if cfg.StallTimeout <= 0 {
		cfg.StallTimeout = 2 * time.Minute
	}
	if cfg.ProgressEvery <= 0 {
		cfg.ProgressEvery = time.Minute
	}
	if cfg.VerifyTimeout <= 0 {
		cfg.VerifyTimeout = 5 * time.Minute
	}
	if cfg.Attempts <= 0 {
		cfg.Attempts = 6
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Client{cfg: cfg, http: httpClient, log: log, pause: sleep, refresh: cfg.RefreshToken}, nil
}

// Path normalizes a remote path: "backups/x" and "/backups/x/" become "disk:/backups/x".
func Path(p string) string {
	if strings.HasPrefix(p, "disk:/") || strings.HasPrefix(p, "app:/") {
		return strings.TrimSuffix(p, "/")
	}
	return "disk:/" + strings.Trim(p, "/")
}

// Put uploads localPath to remotePath and checks size, MD5 and SHA-256 of the stored copy.
// An identical file already there counts as done; a different one is ErrMismatch and is left untouched.
func (c *Client) Put(ctx context.Context, localPath, remotePath string, digest offload.Digest) (bool, error) {
	remotePath = Path(remotePath)

	existing, err := c.stat(ctx, remotePath)
	if err != nil {
		return false, err
	}
	if existing != nil {
		return false, compare(existing, digest, remotePath)
	}

	if err := c.ensureFolder(ctx, path.Dir(remotePath)); err != nil {
		return false, err
	}

	err = c.upload(ctx, localPath, remotePath, digest.Size)
	if errors.Is(err, errExists) {
		// Someone stored it between the check and the upload (another process, a retried request).
		existing, statErr := c.stat(ctx, remotePath)
		if statErr != nil {
			return false, statErr
		}
		if existing != nil {
			return false, compare(existing, digest, remotePath)
		}
	}
	if err != nil {
		return false, err
	}

	if err := c.verify(ctx, remotePath, digest); err != nil {
		return true, err
	}
	return true, nil
}

// ---------- resources ----------

type resource struct {
	Type   string `json:"type"`
	Size   int64  `json:"size"`
	MD5    string `json:"md5"`
	SHA256 string `json:"sha256"`
}

func compare(r *resource, d offload.Digest, remotePath string) error {
	if r.Type != "file" || r.Size != d.Size || !strings.EqualFold(r.MD5, d.MD5) || !strings.EqualFold(r.SHA256, d.SHA256) {
		return fmt.Errorf("%w: %s (remote %s, %d bytes, md5 %s; local %d bytes, md5 %s)",
			offload.ErrMismatch, remotePath, r.Type, r.Size, r.MD5, d.Size, d.MD5)
	}
	return nil
}

// stat returns the resource at remotePath, or nil when there is none.
func (c *Client) stat(ctx context.Context, remotePath string) (*resource, error) {
	query := url.Values{"path": {remotePath}, "fields": {"type,size,md5,sha256"}}
	var r resource
	err := c.call(ctx, "stat "+remotePath, http.MethodGet, "/resources?"+query.Encode(), &r)
	if apiStatus(err) == http.StatusNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

// ensureFolder creates the folder and any missing parents, remembering the ones that exist.
func (c *Client) ensureFolder(ctx context.Context, folder string) error {
	if folder == "disk:" || folder == "app:" || strings.HasSuffix(folder, ":/") {
		return nil
	}
	if _, ok := c.folders.Load(folder); ok {
		return nil
	}
	query := url.Values{"path": {folder}}
	err := c.call(ctx, "create folder "+folder, http.MethodPut, "/resources?"+query.Encode(), nil)
	if apiCode(err) == "DiskPathDoesntExistsError" {
		if err := c.ensureFolder(ctx, path.Dir(folder)); err != nil {
			return err
		}
		err = c.call(ctx, "create folder "+folder, http.MethodPut, "/resources?"+query.Encode(), nil)
	}
	if err != nil && apiCode(err) != "DiskPathPointsToExistentDirectoryError" {
		return err
	}
	c.folders.Store(folder, true)
	return nil
}

var errExists = errors.New("remote path already exists")

// upload sends the file. Every attempt asks for a fresh upload link: a link is single-use and expires.
func (c *Client) upload(ctx context.Context, localPath, remotePath string, size int64) error {
	query := url.Values{"path": {remotePath}, "overwrite": {"false"}}
	return c.retry(ctx, "upload "+remotePath, func(ctx context.Context) error {
		var link struct {
			Href   string `json:"href"`
			Method string `json:"method"`
		}
		err := c.callOnce(ctx, http.MethodGet, "/resources/upload?"+query.Encode(), &link)
		if apiStatus(err) == http.StatusConflict {
			return permanent(errExists)
		}
		if err != nil {
			return err
		}

		file, err := os.Open(localPath)
		if err != nil {
			return permanent(err)
		}
		defer file.Close()

		uploadCtx, cancel := context.WithTimeout(ctx, c.cfg.UploadTimeout)
		defer cancel()
		method := link.Method
		if method == "" {
			method = http.MethodPut
		}
		watch := transfer.Options{Name: remotePath, Size: size, ProgressEvery: c.cfg.ProgressEvery, StallAfter: c.cfg.StallTimeout, Logger: c.log}
		return transfer.Send(uploadCtx, file, watch, func(ctx context.Context, body io.ReadSeeker) error {
			req, err := http.NewRequestWithContext(ctx, method, link.Href, body)
			if err != nil {
				return permanent(err)
			}
			req.ContentLength = size
			req.Header.Set("Content-Type", "application/octet-stream")
			resp, err := c.http.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusAccepted {
				_, _ = io.Copy(io.Discard, resp.Body)
				return nil
			}
			return readAPIError(resp)
		})
	})
}

// verify waits until the uploaded file shows up with its hashes, then compares them.
// A copy that does not match is deleted, so the next try can upload again.
func (c *Client) verify(ctx context.Context, remotePath string, digest offload.Digest) error {
	deadline := time.Now().Add(c.cfg.VerifyTimeout)
	delay := 500 * time.Millisecond
	for {
		r, err := c.stat(ctx, remotePath)
		if err != nil {
			return err
		}
		if r != nil && r.MD5 != "" && r.SHA256 != "" {
			if err := compare(r, digest, remotePath); err != nil {
				query := url.Values{"path": {remotePath}, "permanently": {"true"}}
				if delErr := c.call(ctx, "delete bad copy "+remotePath, http.MethodDelete, "/resources?"+query.Encode(), nil); delErr != nil {
					return errors.Join(err, fmt.Errorf("delete the bad copy: %w", delErr))
				}
				return err
			}
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("uploaded %s did not appear with its hashes within %s", remotePath, c.cfg.VerifyTimeout)
		}
		if err := c.pause(ctx, delay); err != nil {
			return err
		}
		delay = min(delay*2, 10*time.Second)
	}
}

// ---------- API calls ----------

// call does one API request with retries and decodes a JSON answer into out (if not nil).
func (c *Client) call(ctx context.Context, what, method, endpoint string, out any) error {
	return c.retry(ctx, what, func(ctx context.Context) error {
		return c.callOnce(ctx, method, endpoint, out)
	})
}

func (c *Client) callOnce(ctx context.Context, method, endpoint string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.CallTimeout)
	defer cancel()
	token, err := c.token(ctx)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.cfg.APIURL+endpoint, nil)
	if err != nil {
		return permanent(err)
	}
	req.Header.Set("Authorization", "OAuth "+token)
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		c.expire(token)
	}
	if resp.StatusCode >= 300 {
		return readAPIError(resp)
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("decode %s answer: %w", endpoint, err)
	}
	return nil
}

// APIError is an error answer of the Yandex.Disk API.
type APIError struct {
	Status     int
	Code       string // e.g. DiskNotFoundError, DiskPathDoesntExistsError
	Message    string
	RetryAfter time.Duration
}

func (e *APIError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("yadisk: http %d", e.Status)
	}
	return fmt.Sprintf("yadisk: http %d %s: %s", e.Status, e.Code, e.Message)
}

func readAPIError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	var payload struct {
		Error       string `json:"error"`
		Description string `json:"description"`
	}
	_ = json.Unmarshal(body, &payload)
	apiErr := &APIError{Status: resp.StatusCode, Code: payload.Error, Message: payload.Description}
	if apiErr.Code == "" && len(body) > 0 {
		apiErr.Message = strings.TrimSpace(string(body))
	}
	if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds > 0 {
		apiErr.RetryAfter = time.Duration(seconds) * time.Second
	}
	return apiErr
}

func asAPIError(err error) *APIError {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr
	}
	return nil
}

func apiStatus(err error) int {
	if apiErr := asAPIError(err); apiErr != nil {
		return apiErr.Status
	}
	return 0
}

func apiCode(err error) string {
	if apiErr := asAPIError(err); apiErr != nil {
		return apiErr.Code
	}
	return ""
}

// ---------- retries ----------

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

func permanent(err error) error { return &permanentError{err} }

// retryable: network failures, 401 (the token is refreshed on the next attempt), 408, 429 and 5xx except 507 (Disk is full).
func retryable(err error) bool {
	var pe *permanentError
	var ae *authError
	if errors.As(err, &pe) || errors.As(err, &ae) {
		return false
	}
	if apiErr := asAPIError(err); apiErr != nil {
		switch apiErr.Status {
		case http.StatusUnauthorized, http.StatusRequestTimeout, http.StatusTooManyRequests:
			return true
		case http.StatusInsufficientStorage:
			return false
		default:
			return apiErr.Status >= 500
		}
	}
	return true
}

func (c *Client) retry(ctx context.Context, what string, fn func(context.Context) error) error {
	delay := 2 * time.Second
	for attempt := 1; ; attempt++ {
		err := fn(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt >= c.cfg.Attempts || !retryable(err) {
			if pe := (*permanentError)(nil); errors.As(err, &pe) {
				err = pe.err
			}
			return fmt.Errorf("%s: %w", what, err)
		}
		wait := delay
		if apiErr := asAPIError(err); apiErr != nil && apiErr.RetryAfter > wait {
			wait = apiErr.RetryAfter
		}
		c.log.Warn("yadisk_retry", "op", what, "attempt", attempt, "wait", wait.String(), "error", err)
		if err := c.pause(ctx, wait); err != nil {
			return err
		}
		delay = min(delay*2, time.Minute)
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
