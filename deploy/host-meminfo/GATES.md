# Gates: Host memory budget

Scope: host exporter, safe budgeting, release ordering, status and required validation.

- [x] G1: Host terms constrain admission and release in one tick; stale inputs reserve memory; Always protection follows host floor.
  CHECK: go test ./internal/warmkeeper/ -count=1
  EXPECT: /^ok[ \t]+vram-governor\/internal\/warmkeeper[ \t]/m
  EVIDENCE: direct Go 1.23.4 process; cwd repository root; exit=0; EXPECT match=true; SHA256=1600d7efefe9b5c4f304dcd5cfb4b644472db154bbc47029e133fc8525ca29d6

- [x] G2: Exporter atomically publishes real host terms and documented systemd and CT200 directory mount instructions are complete.
  CHECK: python -B deploy/host-meminfo/test_exporter.py
  EXPECT: /(?:^|\n)OK(?:\r?\n|$)/
  EVIDENCE: direct Python 3 process; cwd repository root; exit=0; EXPECT match=true; three fixtures passed; SHA256=6a72fe0c569c3db0e735dd86494c63711b7d9ad9d5ea8ecc14da95e125488f87

- [x] G3: Required gofmt, native and Linux vet, and complete internal/cmd tests pass.
  EVIDENCE: gofmt -l changed Go files empty; final native vet exit=0; final Linux vet exit=0; full requested suite exit=0 (GOMAXPROCS=2, short temporary paths, isolated build cache); SHA256=97c988b19310f7e229771d9b3162b287c66dafb6c96f48896eeab792d8901a8b

- [x] G4: Only authorized files changed, existing non-ASCII characters preserved, and no commit created.
  EVIDENCE: git diff --check clean; allowed paths only; original non-ASCII sequences unchanged; new text UTF-8; no commit performed; test scratch directory and temporary drive alias removed.

Validation environment: Windows/amd64, Go 1.23.4. Earlier attempts hit inaccessible inherited temp/cache paths, Unix-socket path limits, and a timing-dependent API restart test failure. The final complete suite passed with GOMAXPROCS=2 and a short temporary drive alias; no test was skipped.
