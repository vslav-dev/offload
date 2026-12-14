package transfer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// slowSend reads the body in chunks with a pause between them, then waits for the answer.
func slowSend(chunk int, pause, answer time.Duration) func(context.Context, io.ReadSeeker) error {
	return func(ctx context.Context, body io.ReadSeeker) error {
		buf := make([]byte, chunk)
		for {
			_, err := body.Read(buf)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(pause):
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(answer):
			return nil
		}
	}
}

func TestSend(t *testing.T) {
	const size = 100
	tests := []struct {
		name         string
		send         func(context.Context, io.ReadSeeker) error
		wantErr      string
		wantStalled  bool
		wantProgress int // upload_progress lines
	}{
		{name: "fast upload logs nothing", send: slowSend(size, 0, 0)},
		{name: "slow but moving upload is not stalled", send: slowSend(10, 50*time.Second, 0), wantProgress: 8},
		{name: "a long wait for the answer after the body is out is not a stall", send: slowSend(size, 0, 10*time.Minute), wantProgress: 10},
		{name: "upload that stops moving is aborted", send: slowSend(30, time.Hour, 0), wantErr: "upload aborted at 30B of 100B (30%)", wantStalled: true, wantProgress: 2},
		{
			name: "a failure says how far it got",
			send: func(_ context.Context, body io.ReadSeeker) error {
				_, _ = io.CopyN(io.Discard, body, 25)
				return errors.New("connection reset")
			},
			wantErr: "upload aborted at 25B of 100B (25%): connection reset",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs bytes.Buffer
				err := Send(t.Context(), bytes.NewReader(make([]byte, size)), Options{
					Name: "f", Size: size, ProgressEvery: time.Minute, StallAfter: 2 * time.Minute,
					Logger: slog.New(slog.NewTextHandler(&logs, nil)),
				}, tt.send)

				if tt.wantErr == "" && err != nil {
					t.Fatalf("Send() error = %v", err)
				}
				if tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
					t.Fatalf("Send() error = %v, want it to contain %q", err, tt.wantErr)
				}
				if got := errors.Is(err, ErrStalled); got != tt.wantStalled {
					t.Fatalf("errors.Is(err, ErrStalled) = %v, want %v (err %v)", got, tt.wantStalled, err)
				}
				if got := strings.Count(logs.String(), "upload_progress"); got != tt.wantProgress {
					t.Fatalf("progress lines = %d, want %d:\n%s", got, tt.wantProgress, logs.String())
				}
			})
		})
	}
}

func TestSeekMovesTheCount(t *testing.T) {
	c := &countingReader{r: bytes.NewReader(make([]byte, 10))}
	_, _ = io.Copy(io.Discard, c)
	if _, err := c.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if got := c.n.Load(); got != 0 {
		t.Fatalf("count after rewind = %d, want 0", got)
	}
}
