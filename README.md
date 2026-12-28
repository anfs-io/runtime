# runtime

Compiled programs of the anfs toolkit. `go/` is one Go module (`github.com/anfs-io/runtime/go`);
its one program is `anfsd`, the anfs daemon. Its version is anfs's (v0.50.0): runtime is released
in lockstep with the kernel (anfs/kernel) and the event spec (Release, below).

## anfsd

The events are the profile of **[anfs-io/events](https://github.com/anfs-io/events)** (SPEC.md:
one CloudEvents 1.0 profile for every layer, anfs, cnfs, lgat; its conformance examples are
vendored in `go/internal/cloudevent/testdata/spec/`, `VERSION` naming the commit, and the Go tests
run every one through the parser and the schema).

anfsd is **the shipper**: it tails the event log the tools write
(`~/.local/state/anfs/events/<space id|machine>/<YYYY-MM>.jsonl`, one event per line: the kernel's
`lib/anfs/events.sh`, and any layer's producer that appends to the spool) and publishes each line,
as it is, to the NATS JetStream stream `ANFS` (subjects `anfs.<scope>.<type without io.>`:
`anfs.<id>.anfs.run.completed`, `anfs.machine.anfs.container.started`,
`anfs.<id>.cnfs.partitia.report.filed`; `Nats-Msg-Id` the event's id, a 24 h duplicate window, so
each event is in the stream once; a body over 4095 bytes is refused by the stream). It is not a
broker: NATS is (anfs/nats). The files stay the complete, permanent record; the stream is a
bounded window (90 days, 1 GiB) for programs.

And **the recorder**: a layer may also publish to NATS directly (its NATS user, anfs/nats's
`ANFS_NATS_ORGANIZATIONS`). The consumer `anfsd-recorder` reads every message and appends each event whose
id is not already in its month's files to `<scope>/<YYYY-MM>.bus.jsonl`, in the canonical form;
the spool's own lines are found and skipped, invalid or mismatched messages are terminated and
logged. The shipper never reads `.bus.jsonl`, so nothing recorded is published again.

It is also **the dispatcher and supervisor** (agents/02b): the dispatch routes of every
installed space (`space.yml`'s `agm.routes`, beside agm's coordinator, `agm.coordinator`;
anfs-gptfs Q25, Q33 b; the kernel's AGENTS.md, "Dispatch"; each `on:` an event, a map or a bare
type, and `wake: coordinator`; anfsd's own `anfsd.routes` are the notify routes, `notify: person`,
below) are read by one parser here (anfs-98gdy: a block per package, read only by its package:
anfsd calls no wsm: the installed spaces, their blocks as `sections` and the policies merged down
them are wsm's projection on the bus, the keys `spaces.<host>` (the list) and `space.<host>.<space
id>` (each) in wsm's KV bucket that `wsm projection apply` publishes (anfs-1e99h Q6), and anfsd
reads its own block from it; agm's
coordinator and routes are agm's projection, the key `routes.<host>.<space id>` in agm's bucket
that `agm route apply` publishes (Q5). A projection missing dispatches nothing (Q13): without
wsm's list no space loads, not even the last ones read; a space without its own key or agm's has
one route of status `missing` saying why; `anfsd routes <space.yml>` reads the files
named; the shape before the blocks, `rules:`, `approvals:`, `agents:` and the rest at the top,
`dispatch:` and `notify:` anywhere, is refused with `next: wsm migrate <space>`, never read; a
`wake:` route in `anfsd.routes` is invalid, saying it is agm's; the routes are read again when a
projection changes), matched against the stream through the durable consumer `anfsd-dispatch`,
and each match is a run: an agent CLI (claude, opencode, pi, antigravity) started in an `agm job`
job, in its own session, with the access its harness can enforce, its life recorded in
`~/.local/state/anfs/tools/anfsd/runs/<run id>/` and as `run.*` events (A2A's task states).

**A space has one standing position, its coordinator** (anfs-5biq8: roles are retired).
`agm.coordinator` is a map: `harness` (default claude; `none`: no coordinator), `model`,
`budget_usd`, `concurrency` (1), `queue` (10), `tools`, `disallowed_tools`, and agm's `wake`,
`window` and `arm` (accepted, ignored here); any other key (`agent:`, `run:`, `session:`) is
refused. `agm.agents` is refused, never read. A rule's `wake:` names the coordinator only (any
other value is invalid: "wake: names the coordinator, a space's one standing position (roles are
retired)"); a space with no coordinator makes its `wake:` rules invalid. A rule's run is the
coordinator's headless work: its `harness`, `model`, `budget_usd`, `tools` and
`disallowed_tools` are the rule's over `agm.coordinator`'s; `concurrency` and `queue` are
`agm.coordinator`'s, one pool per space. The run is the coordinator's: its actor is its session
(`ANFS_ACTOR`, `<harness>:<last 8 of the run id>`) and its events are stamped with the space
(`actorspace`); there is no role (`run.json` has no `role` or `address`, a run no `ANFS_AS`:
anfs-5biq8). A rule's `on.type` is
the short type (`report.*`; another layer's with its namespace, `cnfs.partitia.*`), its `on.data`
and `{{data.<key>}}` read data's top-level strings (a number or an object never matches and
renders empty). `run.completed` (and `run.failed` when known) carries the run usage: `model`,
`input_tokens`, `output_tokens`, `cost_usd` (claude's stream; the rule's model otherwise).

A run is fenced (agents/02d). Its **environment is an allow-list**: a working shell, the XDG
paths, `ANFS_*`, and claude's own credential for claude; never `SSH_AUTH_SOCK`, `GH_TOKEN` or
anything else anfsd's environment holds; git asks nobody and uses no credential helper. **Its own
events** go into its spool, `runs/<run id>/events/` (`$ANFS_EVENT_SPOOL_DIR`, the one directory of
the run's it may write; the kernel's `anfs_event_log` writes there), and anfsd moves each line into the log
with the run's identity stamped (`actor`, `actorspace`, `actorrun`; a differing claim, or a line's
`actorrole`, retired, kept in `actorclaimed`), refusing `run.*`, a line whose directory is not its scope, and anything
past `ANFS_ANFSD_RUN_EVENTS_MAX` (1000).
**What a harness loads** is only what anfsd hands it: claude runs with `--setting-sources=` (no
user, project or local settings file: no hooks, `env` or plugins from them), `--strict-mcp-config`
(no MCP server), the person's `~/.claude/CLAUDE.md` excluded, its shell unable to read the
credential files (`sandbox.filesystem.denyRead`) or its own key, and with no network;
`ANFS_ANFSD_CLAUDE_BARE=on` adds `--bare` for a host that authenticates with an API key. pi gets
`--no-extensions --no-mcp --no-skills --no-prompt-templates --no-approve`; opencode its
`OPENCODE_DISABLE_*` and `OPENCODE_PURE` (its global config has no switch).
**Known gap**: `~/.config/anfs` (the machine's settings: `machine.yml`, the sources and organizations lists) is unwritable for a claude run (`sandbox.filesystem.denyWrite` and Edit/Write/NotebookEdit deny rules; `anfs source|organization add|remove|set` are write-grant commands, denied). Antigravity and pi cannot deny a write path, so a run of either could write there; recorded, not fixed.
**What a run may not run is derived from the commands' grants** (anfs-x11ls): every command of
the toolkit whose grant is not read (the method table, `anfs __rpctable`'s rpc.discover document:
`x-anfs-grant`; through anfs's forwarders too, `anfs package install`; every tool's `implode`) is
denied unless the rule's `tools:` name it (`Bash(wim new:*)`; a bare `Bash` names none), and
`harness.Never` (`git push`, `gh`, `sudo`, `launchctl`, `systemctl`, `anfs rpc`) always is. A
command renamed or added is denied until a rule names it, never opened by a list falling behind.
The table is read on the first run and again when it is stale; a run whose denials cannot be read
does not start. The footer says the rule's opened ones.
**A run's action level is its tool set, never its prompt** (anfs-f03d): `agm.coordinator` or a
rule declares `tools:` (and `disallowed_tools:`), Claude Code's permission rules (`Read`, `Edit`,
`Bash(git commit:*)`; the file tools bare: access: and the job give their paths; the rule's
replace the coordinator's). claude gets `--tools` (the names: nothing else exists for the run), `--allowedTools` (the
rules but the file tools, which the settings approve per path), `--disallowedTools`, and
`--permission-mode manual --permission-prompts none`: nobody answers, what is not approved is
denied. A rule that declares none gets `Read Grep Glob` (read-only). A harness that cannot be held
to a tool set (opencode, pi, antigravity) is `unavailable`. `anfsd routes` shows each rule's
TOOLS. anfsd keeps `CLAUDE_CODE_SUBPROCESS_ENV_SCRUB=1` in the run and asks for no permission mode
the scrub would force back to default (dontAsk did: the "Permission mode forced to default" warning).

**Backpressure delays, with bounds**: a full queue or a spent `rate:` holds a run (submitted, with
`held: rate|queue`; `run.submitted` says so) instead of rejecting it, unless the rule says
`overflow: reject`; at most `hold:` (20) runs per rule, beyond that `run.rejected` (`hold: 20
full`). Held runs leave hold oldest first when the queue has room and the rule's window frees a
start (one timer per rule while it holds runs), survive a restart (they are records), and are
checked against `stale` again when they would start. `rate:` counts runs as they enter the queue.
**Spend and the kill switches** (anfs-f03d; `supervise/guard.go`), checked by the scheduler before
every start: the pause, current state on the bus (anfs-1e99h; `internal/kv`): a
`dispatch.pause` key in an owner's KV bucket (`agm dispatch pause|resume` write agm's; the breaker,
after `ANFS_ANFSD_BREAKER` (3) runs failing in a row, anfsd's own), `{"paused":…,"since":…,"by":…,
"reason":…}`, the newest by `since` holding (a pause wins a tie). anfsd names no bucket but its
own: it lists them all and watches each. It fails closed: NATS away, a bucket not read, no
`dispatch.pause` anywhere or one it cannot read, and nothing starts. `anfsd migrate` moves an
older anfsd's flag file (`~/.local/state/anfs/tools/anfsd/paused`) into its bucket, leaving the file; the budget per event (each run's cost, its harness's `total_cost_usd` or, when it said
nothing, its whole allowance, is `cost_usd` in `run.json`; a run whose trigger event's runs spent
its rule's `budget_usd` is rejected `budget`, a run that starts gets the rest as
`--max-budget-usd`); and the daily ceiling `ANFS_ANFSD_DAILY_USD` (20): the last 24 h's spend plus the
working runs' allowances plus the next run's stays under it, else runs wait; anfsd writes the
count to `~/.local/state/anfs/tools/anfsd/dispatch.json` (`day_usd`, `reserved_usd`, `ceiling_usd`, `at`) for
`anfs bus status`. A rule this machine lacks
a program for (its harness, `agm` for a `job:`) is `unavailable`, not `invalid`. The trigger's
`traceparent`/`tracestate` reach the run as `TRACEPARENT`/`TRACESTATE`. With
`ANFS_ANFSD_RUN_UNITS=systemd` (Linux) each run is a transient unit, `systemd-run --user --wait
--unit=anfs-run-<run id>.service` (`supervise/units.go`): one cgroup killed as a whole by a timeout
or `agm session remove` (`systemctl --user kill`).

**No long-running agents** (anfs-5biq8): `agm up`, `agm down`, `agm status` and `agm __exec` are
retired, and anfsd supervises no agent beyond its runs (`internal/resident`, `ANFSD_AGENTS` and
`ANFSD_AGENTS_TICK` are gone; `ANFS_ANFSD_AGM` stays, a `job:` runs it). Their successor is anfs-t1eky:
anfsd starting a headless coordinator on a message.

An event rejected for `queue` or `rate` is unhandled; `agm session create --event` asks for a run
of it after all with a key in agm's bucket, `session.create.<host>.<uuid7>` (anfs-1e99h Q7): the
run skips stale, rate and loop. `agm session remove` asks the same way, `session.remove.<host>.<run
id>`: anfsd cancels the run (SIGTERM to its group or unit, SIGKILL after 30 s; a landing one's
approval expires). anfsd acts on each request once, at its start when it was down, and answers it
with the same key in its own bucket; agm removes its key once it read the answer, anfsd its answer
then.

**Landing** (agents/04): a rule may say which steps follow a run that ends with commits,
`land: [merge, install]` (merge first; then install, push), and the check anfsd runs in the job
first, `verify:` (an argv, templates allowed; required with `land:`). When the harness exits 0
with commits and the verdict fixed, anfsd runs `verify:` (`run.working`, data `step: verify`); a
failure is `run.failed reason=verify`, nothing requested, then its outcome (below). Then it records an **approval** for the merge
(`~/.local/state/anfs/tools/anfsd/approvals/<id>/`: `approval.json` with the shas, the counts and **the exact
commands approve will run**, `commits.txt`, `diffstat.txt`, `verify.log`) and emits
`approval.requested`; the run is `auth-required` and holds no slot. Given, anfsd performs the step
with those fixed argv and no shell (merge: checks, then `git -C <origin> merge --ff-only <head>`
per repo, `source.pulled` for each source that moved (a repo whose origin is
`$_ANFS_SOURCES_DIR/<org>/<label>` is the source `<org>/<label>`); install: `ppm install <org>/<name> -y`
for each installed package the merge changed, never `anfsd` or `nats`, which restart the bus
under it; push: `git -C <origin> push origin main:main`), emits `approval.done` or
`approval.failed`, and requests the next step; the run completes when every step is done or
skipped (`run.completed`, data `landed`).
Refused: `approval.refused`, the run `canceled`. An approval expires, never by time: the job
branch moved, main diverged, the job gone, the run stopped (`agm session remove`), a newer policy.

**Outcomes** (agents/04 outcomes): the inbox gets only what needs the person. anfsd reads the agent's verdict, the last `VERDICT: fixed | already-fixed | not-a-bug | needs-decision` line of its final answer and the reason after it, into the run record (`verdict`, `verdict_reason`; no line: `fixed` with commits, `needs-decision` without), and for a run of a rule with `land:` whose harness exited 0: fixed with commits goes to `verify:` and the approvals; a `verify:` that fails the first time is redispatched once by anfsd itself (`redispatch_by: anfsd`, through the dispatcher, the check's last 40 lines in the new run's prompt, the job and its commits reused), never a second time for the same rule and event; already-fixed, not-a-bug, needs-decision, a `verify:` that failed again, and a verdict the commits contradict (commits and not fixed, fixed and none) go to the inbox (`outcome: inbox`, `outcome_detail` the why; `agm message ls` lists it as STEP `dispatch`: redispatch or dismiss). The record's `outcome` is `redispatched` (`next` the new run) or `inbox`, and each is a notice: `run.resolved` (data `outcome`, `verdict`, `reason`, `next`, `detail`), which a space's `anfsd.routes` may wake the coordinator on, or tell the person of (`notify: person`; none by default). `agm session create --event` and `agm message answer <id> redispatch` take `--note`: the request's `note`, appended to the run's prompt.

**Who answers** is the space's `anfsd.approvals: {merge, install, push}: person|auto` (default
`person`), a policy (anfs-30w1u): a step a space leaves out is its parent space's, up to the root
space, and a subspace may tighten one (`auto` to `person`), never loosen it (a looser one is not
applied, the stricter stands, and `anfsd routes` warns). anfsd keeps no cascade of its own: it reads
the steps from the rows of `wsm policy ls --json` wsm's projection carries with each space (the
kernel's `lib/anfs/layers.sh` and `lib/anfs/policies`: the rows whose `field` is
`anfsd.approvals.<step>`) at each rule load. What is in force is the policy the person last accepted
(`~/.local/state/anfs/tools/anfsd/policy/<space id>.json`; a space first seen gets all `person`). At each rule
load a tightening (no step from `person` to `auto`: the space's own, or inherited when a space above
it goes from `auto` to `person`) is in force at once, by `anfsd`, without asking (a policy only
tightened needs no consent); a loosening keeps the old policy in force and requests a `policy`
approval, once per distinct content. A policy change, and a push under `push: person`, is answered
only at a terminal. Under `auto` anfsd answers itself (actor `anfsd`, `via: auto`); a merge that changes a
`space.yml` is the person's anyway (the approval names the keys that change, a block's by its key:
`anfsd.approvals`, `agm.coordinator`). **An answer arrives on the bus** (anfs-1e99h): the kernel's `agm message answer`
(the ui through its grant) refuses inside a run, asks at the terminal for what needs one, and
writes `message.answered` (data `kind` approval or unhandled, `verb`, `via`, `reason`,
`through`, `terminal`); anfsd's durable consumer `anfsd-inbox` takes only a line of this host's
that no run wrote (no `actorrun`) and whose actor is no claim (no `actorclaimed`), never
anfsd's; it checks the answer, emits `approval.given`/`.refused` with that actor, and acts. One
written while anfsd is down is acted on at its start. An `approval.*` line in any spool is a
record, never an answer. When anfsd **settles** an approval it keeps what the answer led to in
the record (`outcome`: `lines`, `failed`): per step (`merged kernel f98e452..6d5753b
(fast-forward)`, `installed anfs/pcm`, `closed r-…`, the failure and its `step.log`), what is
left by hand, and what follows (the next approval and its id, or the run's end); `agm message
answer --wait` prints it. The record carries also `closed` (the report close's outcome),
`next_id` (the approval requested after it), `skipped` (the run's steps skipped after it) and
`settled` (written last, once the step is performed and the next step requested or the run
ended). `agm message send --to person --ask merge|install|push --job J` writes `message.sent`
(data `kind` approval, `step`, `job`, `job_dir`, the job's directory, and `repos`; subject the
approval's id, agm's), which anfsd records as a request for a job worked in by hand (the person's;
the job read from `job_dir`'s `.job.yml`, agm asked nothing: anfs-1e99h Q9), in the space it was asked from
(the event's scope; its coordinator hears the outcome); one it cannot record is
`approval.failed` (`reason` invalid). Unhandled dispatch work (a run rejected for
stale, loop, queue or rate, one held, or an outcome in the inbox) can be dismissed the same way
(`inbox.dismissed`, `dismissed.json` in its record; a held run is canceled), or redispatched (`agm session create --event`; a run
held for the rate is released from that hold).

**anfsd's state on the bus** (anfs-1e99h Q7 a): what the tools read of anfsd's records is in
anfsd's own KV bucket, so agm (and the ui through it) reads the last-known state with anfsd down
and never anfsd's files. `summary.<host>`, `unhandled.<host>` (the unhandled work's run ids, the
dismissed marked), `run.<host>.<id>` (run.json with its directory, whether it has output, the
bytes of its spool not yet moved into the log, the trigger event, its dismissal and its verify
log's last 20 lines), `approval.<host>.<id>` (approval.json with commits.txt, diffstat.txt and
the verify tail), and `anfsd.<host>` while anfsd runs (pid, start, version). A run or an approval
stays there while open and for 30 days after; each value one line of JSON, 60 KiB at most (cut
in a known order, `"cut": true`). A run's output stream is read through `anfsd log <run>
[--follow] [--raw]` (anfsd's own files, anfsd down too). agm's watch (its own service) keeps a
copy of these keys in agm's state as they change, and agm's commands read that.

**The inbox's summary** (agents/06b): `summary.<host>`, what waits on
the person per space, so a Claude session's prompt hook (anfs/claude's adapter, `~/.local/lib/wsm.d/claude/hook`) can show
one line without reading every record (`agm message count --json` reads agm's copy of it): `{"v":1,"total":N,"spaces":{"<space id>":{"space":"anfs",
"approvals":2,"unhandled":1,"oldest":"<UTC>","items":["merge kernel +3 (r-1)","install anfs/pcm"]}}}`
(compact, keys in that order; the first two items, oldest first, as `agm message ls`'s STEP and
WHAT; a request with no space under `machine`; a space with nothing waiting left out). anfsd puts
it, with the other keys that changed, half a second after any approval or run record is saved and
after each answer is read; nothing polls. With anfsd down it is the last state published.

**Notifications** (anfs-hgiui): off until a space turns them on. A space's `anfsd.routes` (anfsd's
own routes, the notify routes; `anfsd routes --notify` lists them, `anfs bus route list`) names the
events it wants told to the person, `- {on: <event type>, notify: person}` (`on:` as a `wake:`
rule's: a bare type or a map with `type`, `subject`, `data`, `space` globs; anfsd's own `run.*`
allowed; `name:` optional; `enabled: false` keeps it off); an invalid one is a warning of the
space, logged once, and tells no one. The consumer `anfsd-notify` (deliver new, explicit ack)
takes those rules' subjects, `anfs.*.anfs.bus.tested`, and `anfs.*.anfs.approval.>` while a rule
names `approval.requested` (its answers drop what was answered in time). The first event of a
space opens a 10 s window; what is still unanswered at its end is one notification for the space
(`anfs: merge kernel +3`, `anfs: 2 approvals waiting`, `anfs:
<short type> <subject>: <data.title>`; the message `agm message ls --to person` when one waits there, else `anfs event
ls`), so an `auto` approval (requested, then given at once) is dropped, and the drop logged. An
approval to someone else than the person is not told. At most one a minute per space: the rest
are counted into the next. The delivery is the kernel's one notifier, `anfs notification send --json --from anfsd
--group anfs-<scope> -- <title> <message>` (a fixed argv, never a shell; anfs/anfs: terminal-notifier,
osascript, notify-send or `ANFS_NOTIFY_CMD`; `ANFS_NOTIFY=off` drops them), its answer kept in
`notify.json` (`ok` with its `via`, `off`, `unavailable`, `failing` with the `error`; how many
were sent on `day`; `rules`, the notify rules loaded; `test`, the last `bus.tested`'s) for
`anfs bus status`, and a log line per notification sent, dropped or failed. `bus.tested` (the kernel's
`anfs bus test`) is told at once, whatever the rules. The old `ANFS_ANFSD_NOTIFY=off` is read
for a while (off, with a warning); `_ANFSD_NOTIFY_CMD` is not read (warned), and a `notify:` list
(at the top or in `anfsd:`) is refused (`wsm migrate`).

**The full suite after a merge** (anfs-io/docs `notes/dev-speed/post-merge.md`): a space's `anfsd.post_merge: {<org>/<source>: [argv...]}`, the source by its id as `source.pulled` names it (the space anfs: `{anfs/kernel: [packages/anfs/tests/all, --slow, --rerun, --no-timing]}`; a bare label or any other key: invalid; the program a path inside the checkout or a program on anfsd's PATH, no templates; invalid: none, the reason in `anfsd routes --json`'s `post_merge_error`) is run on that source's main each time main moves: a `source.pulled` (the merge anfsd landed, a pull by `anfs source update`) whose `to` is on the source's `refs/heads/main` and has no result yet. In the background, outside the land lock: at most one running and one queued per source (a newer commit replaces the queued one), normal priority, under 1 h. The checkout is anfsd's own: `git clone --shared --no-checkout` of the live source into a scratch directory under `/tmp`, then a detached checkout of the commit; never the live checkout's working tree, never a worktree of it. The run has a temp HOME and every `XDG_*` and `TMPDIR` in that directory, of anfsd's environment only PATH, USER, LOGNAME, SHELL and the locale (no `ANFS_*`, `ANFS_WSM_*`, `ANFS_ANFSD_*` or credentials), git asking nobody, stdin `/dev/null`, its own session; the runner's cache directory (`$XDG_CACHE_HOME/anfs`: `tests/all`'s one-full-run lock and file times) is linked to this machine's, and its history lines are appended to this machine's `$XDG_STATE_HOME/anfs/tests/<YYYY-MM>.jsonl` after the run. Kept: `~/.local/state/anfs/tools/anfsd/post-merge/<org>/<source>/<commit>/` (`output.log`, `result.json`) and `<org>/<source>/status.json` (running, queued, last; `anfs bus status` reads it). The outcome is an event in the configuring space, subject the source, actor `anfsd`: `tests.passed` (data `commit`, `summary`: the runner's `N passed, N failed, ...` line verbatim, `log`, `trigger`) or `tests.failed` (also `detail`, and with failing files, from the runner's history lines else its `== <file>` sections, `first`, `files`, `tests`). A run that anfsd's stop interrupted keeps `running` in `status.json` and is queued again at the next start. When two spaces name the same source, the first by id is in force (logged).

**A space can turn anfsd's dispatcher off**: `anfsd.dispatcher: none` in its `space.yml` (absent:
`anfsd`). Its rules are still parsed and shown (status `off`), never loaded nor in the consumer's
filters; its queued and held runs end `run.canceled by=dispatcher:none` at the reload, working
runs go on, and `redispatch` refuses it. The shipper is unaffected.

And **the podman follower** (agents/02c): one child, `podman events --format json --filter
type=container --filter type=pod`, whose container and pod lifecycle (created, started, stopped,
died, removed, paused, unpaused, a change of health; a pod's created, started, stopped, removed)
it writes into the machine scope as `container.<verb>` and `pod.<verb>` (actor `podman`, subject the
name, data `id`, `image`, `pod`, `exit`, `health`, `pcm`; the time podman's own). The same container, status and second
is one event, at most 20 a second. Podman away (not installed, the podman machine stopped): the
child is started again after 5, 10, 30, then every 60 s, with `podman.connected` and
`podman.disconnected` around each connection; nothing polls. `ANFS_ANFSD_PODMAN=off` turns it off.

anfsd runs no `agm session watch`: it is agm's own user service (anfs-1e99h Q8: a service
depends on infrastructure only), installed with anfs/agm.

And, when `ANFS_ANFSD_HOOKS_PORT` is set (off by default), **the webhook receiver** (anfs-mszto):
this machine's own services post their alerts to `http://127.0.0.1:<port>/hooks/<source>/<token>`
(a container reaches it at `host.containers.internal`), and each becomes an event in the machine
scope: GlitchTip's new issues as `error.created` (subject `glitchtip:<org>/issues/<id>`, data the
service, the issue's link, its title, release, environment and `trace_id`), Grafana's alerts as
`telemetry.alert` (subject `grafana:<fingerprint>`, data the rule, `status`, service, route, status
code, the rule's link). A doorbell, not the record: an agent reads the rest from GlitchTip and
Grafana. Deduped by fingerprint (written again when its status changes, or a day later), 10 posts a
second, 1 MiB a body, loopback only. The token (32 random bytes, `~/.local/state/anfs/tools/anfsd/hooks/token`,
0600) is in every path: `anfsd hooks url glitchtip|grafana` prints a source's whole address for the
service's own settings (GlitchTip's bind `webhook=anfsd`, telemetry's `TELEMETRY_ALERT_WEBHOOK`),
never for a log. `anfsd hooks serve` runs the receiver alone, beside a running anfsd.

```
anfsd run          ship, record, dispatch, supervise, land, notify, follow podman until SIGTERM (launchd or
                   systemd runs it: anfs bus start); SIGHUP reads the rules again (anfs bus
                   reload); SIGUSR1 has the lander check what waits
anfsd ship --once  ship what is pending, then exit
anfsd routes [--json] [--notify] [space.yml...]
                   the dispatch routes and their status (agm route list); --notify: the notify
                   routes (anfs bus route list)
anfsd match [--json] --type T [--subject S] [--data K=V]... [--space S] | --event FILE
                   what the routes would do with that event, starting nothing (agm route check)
anfsd render HARNESS                      a run's output as text (agm session logs)
anfsd validate FILE...|-                  every line against the profile: FILE:LINE RULE message,
                   a spool file's scope and month too; exit 1 on an invalid line (anfs validate events)
anfsd inbox answer <id> approve|refuse|dismiss [--actor A] [--via cli|ui]
                   [--reason T] [--through install|push] [--wait SECONDS] [-y] [--json]
                                          an answer through the inbox path (agm message); 77 when it
                                          needs a terminal and has none; --wait: what it led to
anfsd inbox ask merge|install|push --job J [--repo R]... [--space ID [--space-path P]] [--json]
                                          a request for a job worked in by hand (agm message send --to person --ask)
anfsd version
```

It reads `~/.config/anfs/tools/anfsd/anfsd.env` and `anfsd.local.env` (the environment wins), NATS's port and
the `anfsd` user's password from `~/.local/state/anfs/tools/nats/`, and keeps `~/.local/state/anfs/tools/anfsd/`
(`cursors.json`, `anfsd.pid`, `runs/`, `podman.json`, `notify.json`, `approvals/`, `policy/`, `post-merge/`), and publishes their state in its KV bucket. It runs `agm job new|path|env` (`ANFS_ANFSD_AGM`), the harnesses, `podman events`, the notifier, a space's `anfsd.post_merge` suite, and to
land `git` and `ppm install` from its service's PATH (as `ANFS_ACTOR=anfsd`,
with its own environment: a push needs its `SSH_AUTH_SOCK`). It is installed and run by the kernel's `anfs/anfsd` package; a person
uses it through `anfs bus` (status, start, stop, logs).

### Several hosts, one bus (spec 0.50.0)

anfs/nats joins hosts by NATS leaf nodes, only through anfs/dvm's joins (a device's own key,
approved by the hub: anfs-u8krt; no shared-password leaves), and writes
`~/.local/state/anfs/tools/nats/link.env` beside `server.conf` (`ANFS_NATS_ROLE` alone, hub or leaf;
`ANFS_NATS_HOST`, this host's name as anfs's settings have it, any role; `ANFS_NATS_DOMAIN`, this
host's JetStream domain; on a hub `ANFS_NATS_SOURCES` and `ANFS_NATS_SOURCE_SPACES`, the devices
and each one's spaces; `ANFS_NATS_HUBS`, the hubs this host joined and their spaces;
`ANFS_NATS_HUB_DOMAIN`, a leaf's first). anfsd reads it:

- **The host extension.** anfsd's own events carry `host` (`ANFS_HOST`, else link.env's host, else its domain,
  else the OS's short host name, lower-cased), as the kernel's emitter does.
- **A hub** stages each device's `ANFS` in a stream of its own, `ANFS_SRC_<device>` (no subjects;
  `$JS.<device>.API` over the leaf connection, delivered under `$JS.S.<device>`, the only deliver
  subjects the device's NATS account on the hub exports to the hub's; asking for its spaces
  only; kept for the duplicate window and at most `ANFS_ANFSD_STAGING_MAX_BYTES`, 16MiB: it holds what
  is in flight, since ANFS takes from it at once on the same server. JetStream reserves a stream's
  size out of `max_file_store` when it is made, so ANFS and every device's staging stream must fit
  in anfs/nats's `ANFS_NATS_MAX_FILE` together: at the defaults, 2GiB, 1GiB for ANFS and 16MiB
  each, 64 devices; a refusal names those settings),
  and its `ANFS` sources each staging stream here, filtered to the device's spaces (a subject
  transform `anfs.<id>.>` each). The second filter is the one that counts: a leaf may say any
  original subject for a delivery, and a source's own filter is the leaf's to apply. A device
  without spaces is not sourced; the sources are set at each ensure, a device no longer listed
  dropped with its staging stream. The hub's recorder writes the devices' events into this
  host's `.bus.jsonl`.
- **A host that joined hubs** (`ANFS_NATS_HUBS`, `<hub>=<space id>,... ...`) runs a recorder per
  joined hub and space: the durable `anfsd-recorder-<host>-<space id>` on the hub's `ANFS`,
  filtered to `anfs.<id>.>`, its inbox prefix `_INBOX.<host>` (the hub exports these consumers,
  their fetch, info and acks, to the device's account and nothing else of its JetStream); its
  own events are found by id and skipped. The consumer lives on the hub, so
  a device that slept catches up. A host can be a leaf in one join and the hub of another.
- A star, never a mesh: no stream sources a stream that sources it, so nothing loops and nothing
  relies on the duplicate window to stop an echo.
- **Only this host's events act here**: dispatch skips an event whose `host`
  names another host (an event with none is this host's): its record, checkouts, rules and inbox
  are on the host that wrote it (a hub skips its leaves' too).
- **One host tells the person of each event, so nothing is told twice** (anfs-9i7j): the hub, or
  a host alone, runs the notify sink for every host's events (its stream holds its leaves'); a
  space's rule matches a leaf's event as its own (a space has one id on every host), and the text
  names the host (`lgat: merge kernel +3 (r-1) on sapphire`). A leaf runs none (`notify.json`: off,
  `a leaf: the hub <host> notifies`).

## Build and test

Go is `anfs/go` (the version is `go.mod`'s `go` line).

```bash
cd go
go build -o ~/.local/share/anfs/tools/anfsd/dev/anfsd ./cmd/anfsd    # from source: ANFS_ANFSD_BIN in anfsd.local.env
gofmt -l . && go vet ./... && go test -race ./...           # an embedded nats-server and fakes, nothing else
bats test/e2e.bats </dev/null                               # needs nats-server and nats on PATH
go test ./internal/harness -update                          # rewrite the harnesses' golden files
```

## Release

anfsd is released in lockstep with anfs (the kernel's `release.yml`): the kernel, runtime and the event spec
are tagged `v<version>` together at each release, runtime too when it did not change (v0.50.0 is
the first; v0.7.0 to v0.10.0 were never tagged and are its notes). A `v*` tag builds `anfsd-<tag>-<os>-<arch>.tar.gz` for darwin and linux on arm64 and amd64, and
`SHA256SUMS`, attached to the tag's GitHub release (`.github/workflows/release.yml`). The version
is the tag, stamped into the binary (`anfsd version`); nothing in the tree carries it. What each
release brings is in [CHANGELOG.md](CHANGELOG.md), one section per tag (the release's notes:
`gh release edit <tag> --notes-file` with that section). The kernel's `packages/anfsd/pins.yml` pins the
version and the sums (`packages/anfsd/tests/pins --print` in the kernel prints them).
