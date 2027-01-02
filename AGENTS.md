# runtime: for agents

The toolkit's compiled programs. Today: `anfsd` and `dsmd`, the store engine kept resident (Go, `go/`). Plans are in anfs-io/docs
(`units/agents/02-daemon/`, `units/agents/05-spec/`); the event profile is anfs-io/events
(https://github.com/anfs-io/events: SPEC.md, REGISTRY.md, the schema and the conformance examples,
vendored in `go/internal/cloudevent/testdata/spec/`; updating is copying a newer tag's, with its
`VERSION`). The bash side (the packages that install and run anfsd, `anfs bus`) is the kernel's
`packages/{nats,anfsd}`.

## Layout

```
go/go.mod                    module github.com/anfs-io/runtime/go
go/cmd/anfsd                 run | ship --once | rules | match | render | validate | migrate | version | help
go/cmd/dsmd                  serve [--socket] [--scope] [--load] | call | version (lifeboat anfs-sujq3, keel anfs-klmu0)
go/internal/config           anfsd.env (the kernel's settings-file rules), the XDG paths, NATS's port and password,
                             link.env (alone, hub, leaf: spec 0.50.0) and the host's name (Host)
go/internal/cloudevent       the profile (anfs-io/events, anfsv 1): Parse validates an event (an *Error
                             names the spec's rule); Short/FullType/NatsSubject/SubjectParts; Canonical,
                             Noncanonical; Line/Append write one; StampLine (a run's line with its
                             identity), AppendLine, AppendRecorded (.bus.jsonl); conformance_test.go
                             runs the vendored examples through Parse and the schema
go/internal/spool            the month files, complete lines past each cursor, cursors.json; Watch (fsnotify + 30 s)
go/internal/bus              connect (backoff 1/2/5/10/30 s), ensure stream ANFS (max_msg_size: 4095 + the
                             headers) and a hub's staging streams ANFS_SRC_<device> (its sources,
                             filtered by space here), publish with Nats-Msg-Id; testdata: anfs/nats's layer users
go/internal/kv               the bus's current state (anfs-1e99h): every owner's KV bucket listed and watched
                             (Ready fails closed), Get/Prefix across them, Put into anfsd's own; pause.go:
                             dispatch.pause, the newest by since holds, FromFlag (anfsd migrate)
go/internal/shipper          spool -> bus: batches of 256, a token bucket per scope, cursors after the acked prefix
go/internal/space            space.yml's anfsd: block (access, routes: the notify routes, notify: person
                             in notify.go, approvals, post_merge, dispatcher) and agm's coordinator
                             and routes (agm.routes: a route wakes the coordinator, wake:
                             coordinator, its run the coordinator's headless work; roles are retired,
                             agm.agents refused), read from agm's projection on the bus
                             (projection.go: routes.<host>.<space id>; missing: nothing of the space
                             dispatches), a rule's land: and verify: (the one parser: validation,
                             templates, matching, filter subjects; the old top-level keys, dispatch:,
                             notify: refused: wsm migrate; a wake: route in anfsd.routes refused:
                             agm.routes's); Discover: the installed spaces from wsm's projection on the bus
                             (spaces.<host>: their rows, sections, never the file; no wsm called),
                             their anfsd.approvals down the spaces (the rows of wsm policy ls --json
                             it carries, field anfsd.approvals.<step>: policies.go)
go/internal/dispatch         the consumer anfsd-dispatch: rules loaded, events matched, the guards (stale,
                             loop, then rate and the space's queue: held under overflow: delay, up to hold:), one
                             record per rule and event id; Decide (anfsd match); redispatch requests
                             (a note appended to the prompt; RedispatchNow: anfsd's own, at once);
                             a space's anfsd.dispatcher: none
go/internal/supervise        the runs: records (runs/<id>/run.json), the queue, slots per space (its
                             coordinator's runs) and host,
                             start (agm job new/env, setsid, a wrapper that keeps the exit status),
                             timeout, cancel marker, adoption after a restart, run.* events; the
                             run's environment (env.go: the allow-list); its spool (ingest.go); held
                             runs and their rate timers (hold.go); verify: and the hand-over to the
                             lander, a landing run's states (land.go); the agent's verdict
                             (verdict.go) and the outcomes: one automatic redispatch after a failed
                             verify:, the inbox, run.resolved (outcome.go); the
                             kill switches: pause flag, breaker, budget per event, daily ceiling
                             (guard.go); a run as a transient systemd unit (units.go)
go/internal/land             04: approvals (approvals/<id>/), requests, auto, the answers (answer.json,
                             SIGUSR1), performing merge/install/push with fixed argv, expiry, the
                             restart; what a merge needs after it, the tools' (ppm git diff, pcm git
                             diff: git.go installs); the policy in force per space (policy/<id>.json); dismissals;
                             06b: the inbox's summary and anfsd's state on the bus (summary.go,
                             state.go: summary, unhandled, run, approval keys), poked by both stores' OnSave
                             dismissals take Record.Unhandled (an outcome in the inbox too)
                             feedback: an answer's outcome on the record (next_id, skipped,
                             outcome, settled: written last; report.go), agm message answer --wait's;
                             the inbox on the bus (inbox.go: message.answered, message.sent; anfsd-inbox)
go/internal/postmerge        the full suite after a merge (anfsd.post_merge): on each source.pulled a
                             scratch clone of main's commit, the suite with a temp HOME, one running and
                             one queued per source, tests.passed/tests.failed;
                             post-merge/<source>/ (status.json, <commit>/)
go/internal/harness          one file per harness: claude, opencode, pi, antigravity (argv, env, files),
                             the summary of a run's output, its usage (usage.go), the text of its stream
                             limits: pi and antigravity cannot deny a write path, so ~/.config/anfs (claude: denyWrite) is open to them (known gap)
go/internal/notify           the consumer anfsd-notify: the events a space's notify: rules name (none by
                             default; bus.tested always), a 10 s window per space, one a minute;
                             delivered by the kernel's anfs notification send (a fixed argv, its --json answer);
                             notify.json; the hub (or a host alone) for every host's, a leaf none
go/internal/recorder         the consumer anfsd-recorder: what is on the bus and not in a month's files
                             into <scope>/<YYYY-MM>.bus.jsonl, canonical; invalid or mismatched: Term;
                             per joined hub also anfsd-recorder-<host>-<space> on its ANFS (RunJoin)
go/internal/rpc              the toolkit API (anfs-rgori): anfs rpc's wire from one resident server; the
                             method table the CLI's (anfs __rpctable), a mapped method one process
                             (argv.go: __argv's mapping; run.go: the result as anfs rpc makes it;
                             mask.go: a call's command line and stderr with its tool's
                             x-anfs-sensitive values <sensitive>, as anfs rpc masks them), the
                             rest anfs rpc --grant G's, relayed; rpc.discover with no params the
                             table's document, the CLI's own (no tool run; a load in flight waited
                             for; read again on source.pulled); persistent, concurrent connections;
                             TCP with the token line, unix sockets, systemd's (listen.go); a read the
                             table declares x-anfs-served-by forwarded to that server's socket, the tool
                             when it refuses (forward.go); one declared x-anfs-cache: store kept by the
                             versions of the stores it names (cache.go); a version source's watch
                             (<ns>.index.watch) tells it of a move, and the recent reads run again
                             then (watch.go). Names no tool and no server
go/internal/dsmd             dsmd: per document store a snapshot of dsm's SQLite index in memory
                             (sqlite.go: modernc.org/sqlite, CGO_ENABLED=0), refreshed by file events and
                             a 30 s reconcile (watch.go, git.go: blobs, not mtimes), its reads dsm's SQL
                             (reads.go; the fields' places by the spec the index was built from,
                             schema.go: IndexSchema, the index schema they are written for, another
                             one never loaded) and the tools' declared views (views.go), one read socket
                             (server.go); answers only what equals the tool's --json, else 69;
                             dsm.index.watch answers when a snapshot is swapped in (anfsd's). Read only
                             (its writes after zinc). dsmdtest: the tests' sandbox of a store copy
                             (DSMD_TEST_STORE; testdata/sandbox.sh), where the real dsm runs
                             How it works: anfs-io/docs notes/dsmd-for-developers.md
go/internal/podman           podman events -> container.*, pod.* in the machine scope: kept statuses, health
                             changes only, coalesced per container/status/second, 20/s; the child
                             restarted after 5, 10, 30, 60 s; podman.connected/disconnected; podman.json
                             (testdata/events.jsonl: recorded on a Mac, podman 6.1.1)
go/internal/testnats         an embedded nats-server for tests (restartable, same port and store; a
                             config's leafnodes, Leaves, FreePort: bus/leaf_test.go's hub and leaf)
go/internal/testfake         the fakes tests run instead of programs: an agent CLI (as claude, opencode,
                             pi, agy), anfs (notify, the method table), agm (job:
                             path, new, env, with origins as worktrees),
                             wsm, podman (away, or recorded lines), ppm (install recorded, git diff),
                             pcm (git diff)
go/test/e2e.bats             the real nats-server and the built anfsd in a temp HOME
.github/workflows            ci.yml (push, PR), release.yml (v* tags)
```

## Rules

- **A change under `go/` needs anfsd rebuilt and restarted** (`cd go && go build -o
  ~/.local/share/anfs/tools/anfsd/dev/anfsd ./cmd/anfsd`, then `anfs bus restart anfsd`): no tool says it after
  a merge (packages are `ppm git diff`'s, containers `pcm git diff`'s); the coordinator does.
- **Runtime is kernel-level: it never calls or names anything in the extensions (anfs/extensions), and knows no specific agent**
  (the kernel's AGENTS.md, "Layering"). A harness is an adapter in its extensions package behind a contract
  anfsd defines; `internal/harness`'s per-harness code is debt (anfs-io/docs anfs-6g8un), not a
  pattern. Checked by the kernel's `tests/layering.sh <this checkout> go`; the known debts are
  `.layering-allow` lines, so only a new name fails.
- **anfsd stays thin.** It moves events between the files and NATS, starts and watches runs,
  lands what a person approved with the commands shown before the answer (04), and hands report
  events to the kernel's renderer. It is not a broker and owns no state a person edits; its one API is the toolkit's
  (`internal/rpc`, anfs-rgori), and that keeps no logic of its own: the method table and every
  refusal are the CLI's, a request one tool's process. Its listeners are the webhook receiver and that: the
  files under `~/.local/state/anfs/tools/anfsd/` and the stream are its only outputs. `anfs bus status`
  reads them and NATS's monitoring port.
- **The files are the record.** Tools only append lines (one `write(2)`, `O_APPEND`, at most 4096
  bytes); anfsd's own events go through `cloudevent.Append` the same way, and what a layer
  publishes to NATS directly the recorder appends to `<YYYY-MM>.bus.jsonl`, so the files stay the
  mirror of everything. Nothing rewrites or deletes a line; the shipper never reads `.bus.jsonl`.
- **The spec is anfs-io/events.** `cloudevent` follows it; a change of the profile is a change
  there first, then a newer tag's examples copied into `testdata/spec/`. Subjects are
  `anfs.<scope>.<type without io.>` for every layer; the short type (`run.completed`,
  `cnfs.x.y`) is what rules and `--type` take, never a subject.
- **Exactly once per event id**: `Nats-Msg-Id` is the CloudEvent id; a cursor moves only over the
  contiguous prefix NATS acknowledged; every consumer is idempotent by event id too.
- **No loops.** Every wait blocks (a channel, a timer, fsnotify); a failure backs off (1, 2, 5,
  10, 30 s). `cmd/anfsd`'s test holds an idle anfsd under 0.2 s of CPU in 10 s.
- One log line per change of state, to stderr (launchd's file, the journal).
- Tests: an embedded server (`internal/testnats`), never a real install; the e2e uses a temp HOME
  and a server on a random port. Never `pkill`; kill by pid.
- Dependencies are pinned in `go.mod`; a new one is a decision in the plan (02b added
  go.yaml.in/yaml/v3 v3.0.5 for space.yml; 05b santhosh-tekuri/jsonschema/v6 v6.0.3, in tests only:
  the spec's schema over its examples; lifeboat Q12 a modernc.org/sqlite v1.64.0 for dsmd).
- **dsmd answers equal or not at all.** A result is byte for byte what the tool's `--json` gives
  through anfs rpc; a params shape it does not answer the same way (a filter, a page, `--up`,
  `--at`, `--sql`, a store in doubt) is 69, and anfsd runs the tool. Its tests compare with the
  real dsm on a sandbox of a store copy (`DSMD_TEST_STORE`: a `git clone` of a docs store, its
  remote removed), never a real store or the live index; without it they skip.
- **An answer is the person's line, never a run's** (anfs-1e99h). The lander acts on
  `message.answered` and `message.sent` (kind approval) only when the line is this host's, no run
  wrote it (no `actorrun`) and its actor is no claim (no `actorclaimed`), never anfsd's; never on
  an `approval.*` line it reads; every `approval.*` event is written by anfsd. Tests land in temp git repositories with the fake `ppm`, `pcm`, `anfs` and `agm`; never a
  real source, remote or install.
- **Never a real harness in a test.** Every agent CLI, `anfs`, `agm` and `wsm` a test runs is
  `internal/testfake`'s, on a PATH of the fakes and the system's (`/usr/bin:/bin`); the e2e bats does
  the same. A harness's flags are checked against `--help` only, by hand.
- **Never a real notification in a test**: the notify sink runs `anfs notification send`, and the `anfs` a
  test finds is `testfake`'s (its calls recorded, its answer from ctl/); the e2e bats's is the fake
  or, in its notify test, the kernel's with `ANFS_NOTIFY_CMD` appending to a file, and every other test
  says `ANFS_NOTIFY=off`.
- **Never the real podman in a test**: `testfake`'s podman (away by default: as a stopped machine),
  and `ANFS_ANFSD_PODMAN=off` where podman is not the subject (a Linux host's `/usr/bin/podman` is on
  the system PATH). No test starts or stops a container or a podman machine.
- **Podman away is not a loop**: the child is started again only after 5, 10, 30, then 60 s; a
  connection up a minute resets that; `cmd/anfsd`'s idle test runs with podman away throughout.
- **A run writes no shared state** (02d): its events go into its own spool and anfsd stamps them
  into the log (`supervise/ingest.go`, `cloudevent.StampLine`); its environment is the allow-list
  in `supervise/env.go` (a new name passes only by a decision in a plan). `testfake`'s harness and
  anfs find their directories beside `HOME`, since `FAKE_*` do not pass the list either.
- **Held runs never poll**: they leave hold on the scheduler's wake-ups and one timer per rule
  while its rate holds them (`supervise/hold.go`); `cmd/anfsd`'s test holds anfsd under 0.2 s of
  CPU in 10 s with a run held on a rate timer.
- **Never the live checkout in a post-merge run**: anfsd clones the commit (`git clone --shared`)
  into a scratch directory and removes it after; never `git worktree add` on a source, never its
  working tree. Tests use a temp git repository as the source and a script committed in it as the
  suite.
- **No spinning on a failing harness**: a run is never restarted but for `retries:` (at most 2,
  30 s then 2 min apart), and `rate:` caps starts per rule; the adopted runs' 10 s check runs only
  while one is adopted.
