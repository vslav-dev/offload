# offload: rules for agents

This is a public, open-source repository. Everything in it can be read by anyone.

## Plans and docs

- Write every plan, design doc and checklist in `plans/` in **English** only. Never use Russian, even if the conversation is in Russian.
- Keep them dry, compressed and technical: short bullet phrases, no narrative, no filler.
- Never mention, link or hint at anything that could identify the owner or their other work: no private repository names, service or product names, server names, hosts, IPs, domains, folder layouts on a real storage account, file paths outside this repository, people, or usage figures from real deployments.
- Describe consumers only generically ("a service that rotates logs", "a backup job").
- Plan numbering and append-only history work as in any project: `plans/NN-short-name.type.md`, append new dated sections instead of rewriting old text.

## Code, tests, commits

- The same rule applies to code comments, examples, test fixtures, README, commit messages and PR descriptions: generic names only (`disk:/backups/app`, `/srv/app`).
- Module path: `github.com/vslav-dev/offload`. Go directive stays at the lowest version consumers need (currently 1.25); do not use newer standard-library APIs.
- The core package and `yadisk` use the standard library only. Third-party dependencies go in their own subpackage (as `s3` does).
- After every change: `go vet ./...`, `golangci-lint run ./...` (0 issues), `go test -race ./...`.
- Tests run against fake servers (`httptest`); never call real storage from tests.
