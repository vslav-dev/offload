# 01 — offload library design

Date: 14.12.2026. Module: `github.com/vslav-dev/offload`, MIT.

## Goal

- Move finished files from a server (database backups, rotated logs, daily data archives, telemetry) to cloud storage.
- Delete the local file only after the stored copy is confirmed identical.
- Backends: Yandex.Disk and S3-compatible storage.
- Work in the background: files become ready at any time; files missed by crashes or outages are picked up later.

## Decisions

- **D1. Backends** behind one contract: store a local file at a remote path and confirm integrity. The consumer picks the backend.
- **D2. Yandex.Disk auth.**
  - OAuth app (client id, secret) plus a refresh token issued once by hand.
  - Access token: exchanged on first use and after a 401, kept in memory only.
  - A rotated refresh token is kept in memory; the configured one is the fallback.
  - Same credentials can be shared by many processes and hosts.
  - No interactive authorization flow.
- **D3. Streaming upload** from disk with an explicit length. A fresh upload link per attempt: links are single-use and expire.
- **D4. Verification.**
  - Size, MD5 and SHA-256 computed in one pass before the upload.
  - After the upload, resource metadata must match all three.
  - 202 Accepted: poll the metadata with backoff until it appears, with a timeout.
- **D5. Idempotency.**
  - An existing remote file is never overwritten.
  - An identical one counts as done.
  - A different one is an error and the local file stays.
- **D6. Modes.**
  - Move: delete the local file after verification.
  - Copy: keep it.
  - No deletes in the cloud, except a copy that failed verification right after our own upload.
- **D7. Background shipping.**
  - One worker per process, sequential queue, deduplicated by local path.
  - The consumer enqueues a file right after its atomic publish.
  - Sources are swept on start and periodically (default 10 min).
  - Source matchers must reject temporary names.
- **D8. Groups.** Files of a group ship in order; the first failure stops the rest. Example: a manifest before its data files.
- **D9. Errors.**
  - Retried with backoff and `Retry-After`: network, 401 (after the token refresh), 408, 429, 5xx.
  - Not retried: 507 (storage full), rejected refresh token.
  - A failed file stays local; the next sweep retries it.
- **D10. Folders.**
  - Remote targets are full folder paths set by the consumer.
  - Missing Yandex.Disk folders are created recursively and cached per process.
- **D11. Shutdown.** Cancels the upload in flight; the file stays and ships after the next start.
- **D12. Observability.**
  - slog events: `offload_shipped`, `offload_failed`, `offload_sweep_failed`, `yadisk_retry`.
  - Optional per-file result callback; queue length.
- **D13. S3.**
  - Content-MD5 on upload, so the storage rejects altered bytes.
  - Then size and ETag (MD5 for single-part objects).
  - Storage class configurable.
- **D14. Dependencies.**
  - Core and `yadisk`: standard library only.
  - AWS SDK v2 only in `s3`.
  - Go directive 1.25.

## Rejected

- Interactive OAuth code flow: no stdin on servers, more state.
- Persisting rotated refresh tokens to disk: extra per-host state, not needed with shared credentials.
- A separate daemon watching folders: extra process; the producing service knows best when a file is ready.

## Risks

- If Yandex starts revoking the old refresh token on every exchange, shared credentials break. Symptom: auth error after a refresh. Fix: one token per host.
- Upload bandwidth competing with the host's own traffic: sequential, background, measure on rollout.

## Checklist

- ✅ Module skeleton, README, LICENSE, `.golangci.yml`
- ✅ Yandex.Disk: OAuth exchange, refresh on 401
- ✅ Yandex.Disk: streaming upload, retries, `Retry-After`
- ✅ Yandex.Disk: size/MD5/SHA-256 verification, 202 polling, bad copy removal
- ✅ Yandex.Disk: recursive folder creation
- ✅ Yandex.Disk: existing file compare, no overwrite
- ✅ S3 backend in its own subpackage
- ✅ Core: synchronous send, background offloader, groups, dedup, sweeps, shutdown
- ✅ Observability: slog events, result callback, queue length
- ✅ Tests on fake servers (`-race`), `go vet`, `golangci-lint` — clean
- ✅ First version tag (v0.1.0)

## Upload progress and stall detection (14.12.2026)

Problem: a fixed overall deadline kills a slow but healthy upload just like a dead one, and a failure gave no hint of how far it got.

Decisions:
- An internal package wraps the upload body in a byte counter and watches it once a second. Both backends use it.
- Progress is logged at a fixed interval (default 1 min), with sent / total, percent, rate and elapsed time. Fast uploads log nothing.
- Stall: the attempt is cancelled when no bytes go out for a fixed time (default 2 min) while the body is still being sent. Waiting for the answer after the whole body is out is not a stall; the per-attempt ceiling (1 h) still bounds it.
- A failed upload reports bytes sent, total and percent.
- Yandex.Disk: a stall is a transient failure. It is retried with a fresh upload link, and the file is sent again from the start (no resumable upload in the REST API).
- S3: the SDK does not retry a cancelled request, so a stall fails the `Put`. The caller retries: sweeps for queued files, the next run for one-off sends.
- Callers no longer need an overall deadline around uploads; it is replaced by stall detection plus the per-attempt ceiling and the attempt limit.

- ✅ Byte counter, progress log, stall cancel, position in errors
- ✅ Yandex.Disk and S3 wired, config fields with defaults
- ✅ Tests: moving upload not stalled, wait after body not stalled, stalled upload aborted and retried, failure position, seek reset
- ✅ `go vet`, `golangci-lint`, `go test -race` — clean
