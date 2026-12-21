# offload

Moves finished files (database backups, rotated logs, daily archives) from a server to cloud storage: upload, confirm the stored copy is byte-identical, and only then delete the local file.

- Backends: Yandex.Disk (`yadisk`, standard library only) and S3-compatible storage (`s3`, AWS SDK v2).
- A local file is deleted only after the stored copy matched its size and hashes (Yandex.Disk: size, MD5, SHA-256; S3: Content-MD5 on upload, then size and ETag).
- An existing remote file is never overwritten: an identical one counts as done, a different one is an error and the local file stays.
- Uploads stream from disk; transient failures (network, 429, 5xx) are retried with backoff and `Retry-After`.
- Long uploads log their progress (`upload_progress`, every minute by default); an upload that sends nothing for 2 minutes is aborted (Yandex.Disk: retried from the start; S3: the `Put` fails). A failed upload reports how far it got.
- Background shipping with a queue and periodic directory sweeps, so files missed by a crash or an outage go later.

## Use

Synchronous, for a backup job:

```go
disk, err := yadisk.New(yadisk.Config{ClientID: id, ClientSecret: secret, RefreshToken: refresh})
result := offload.Send(ctx, disk, offload.File{
	Local:  "/srv/app/backups/app-2026-12-14.zip",
	Remote: "disk:/backups/app-backups",
})
if result.Err != nil { ... }
```

Background, for rotated logs:

```go
o := offload.New(offload.Options{
	Storage: disk,
	Sources: []offload.Source{
		offload.Dir("/srv/app/log/logs-archive", func(name string) bool { return strings.HasSuffix(name, ".zip") },
			"disk:/backups/app-logs", false),
	},
})
o.Start()
defer o.Close()

// right after a new archive is published:
o.Enqueue(offload.File{Local: zipPath, Remote: "disk:/backups/app-logs"})
```

`Group` (several files passed to one `Enqueue`, or returned by a `Source`) ships in order and stops at the first failure: a manifest before its data files. `Keep: true` uploads a copy and leaves the local file. `Retain: 7 * 24 * time.Hour` ships the file now but deletes it locally only once it is that old (modification time): an Offloader remembers shipped files, does not ship them again on later sweeps, and deletes them on the first sweep after their retention ends.

## Yandex.Disk authorization

An OAuth app (client id and secret) and a refresh token issued once by hand. The access token is obtained from them when needed and kept in memory only, so the same credentials work in any number of processes and servers.

## Development

```
go test -race ./...
golangci-lint run ./...
```

Tests run against fake Yandex.Disk and S3 servers.
