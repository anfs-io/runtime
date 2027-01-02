# Changelog

anfsd's releases, newest first. The version is the tag (`anfsd version`); a release's notes are
its section here. core's `packages/anfsd/pins.yml` pins each release's sums. From v0.50.0 anfsd
is released in lockstep with anfs (core's `release.yml`): core, runtime and the event spec are
tagged together with one version, runtime too when it did not change.

## Unreleased

- **dsmd reads a WAL index** (chowder, anfs-48dbt): its snapshot of dsm's index is marked a
  rollback database (the file format's version bytes, 18 and 19, 1) before a connection opens it.
  The backup of a WAL index copied them as 2, and every connection on the image then looked for a
  -wal and -shm memory has none of: "unable to open database file" on every load (anfs/technical's
  store, 2026-12-31 22:06-22:10, when dsm's index was first in WAL). The file is still opened
  read-only. Measured on a copy of anfs/technical's store under three readers and dsm's refreshes:
  a load p50 30 ms, p99 38 ms in WAL against 377 ms (max 879) in rollback mode.
- **rpc.discover from the table** (jersey, anfs-6deiy): with no params it is the method table's
  document, the CLI's byte for byte (`anfs __rpctable`'s discover), so a read runs no tool's
  `__schema` (each went to `anfs rpc` before: 7.6-8.7 s warm, now 0.01 s; cold 15.5 to 7.9 s at
  load 8). Kept by the table's stamps, read again on a `source.pulled` too (a tool's library moved
  where no stamp shows it); while a load runs it waits for that load instead of the CLI composing
  it beside it; a Reload asked mid-load reads it once more after. With params (a method's name or
  glob, `rpc_timeout`, `streaming`) it is still the CLI's.
- **The event renames** (anfs-gptfs step 9, events Unreleased): the post-merge suite and the routes' reload run on `source.pulled` (was `source.updated`), and the lander writes `source.pulled` for each source a merge moved; the notify sink's always-told test is `bus.tested` (was `notify.test`; `anfs bus test`). No aliases: a `source.updated` or `notify.test` line already in the log is not acted on.
- **anfsd's state on the bus, the tools' requests as keys** (anfs-1e99h Q7 a, b; nothing in
  production, no compatibility): anfsd publishes in its own bucket `summary.<host>`,
  `unhandled.<host>`, `run.<host>.<id>`, `approval.<host>.<id>` (the records with what agm shows
  of their files) and `anfsd.<host>` while it runs (internal/land's state.go, by the summary;
  internal/kv's `Skip` keeps them out of anfsd's own view). `inbox/summary.json` and the
  `redispatch/` directory are gone: `agm session create --event` is a `session.create.<host>.<id>`
  key in agm's bucket, `agm session remove` a `session.remove.<host>.<run id>` key (anfsd cancels
  the run itself: `Supervisor.Cancel`), each acted on once and answered with the same key in
  anfsd's bucket (internal/kv's requests.go); a key's change is enough, no SIGHUP. `anfsd log RUN
  [--follow] [--raw]`: a run's output, read from anfsd's own files (agm session logs).

- **No session watch** (anfs-1e99h Q8): `internal/sessionwatch`, `ANFSD_WATCH` and
  `session-watch.json` are gone; `agm session watch` is agm's own user service (anfs/agm installs
  it).
- **The spaces from wsm's projection** (anfs-1e99h Q6): anfsd calls no wsm. `space.Discover` reads
  wsm's bucket: `spaces.<host>` (the installed spaces' list) and `space.<host>.<id>` (each one's
  row, its blocks as sections, with its rows of `wsm policy ls --json`), and agm's projections;
  `ReadPolicies` and the fake wsm are gone. Without the list no space loads, not even the last
  ones read (`space.ErrSpacesMissing`: the dispatcher fails closed); a space without its key loads
  nothing of it (status `missing`). `anfsd routes <file>` asks the bus 2 s
  at most for the space's path.
- **An ask carries its job's directory** (anfs-1e99h Q9): `message.sent` of kind approval has
  `job_dir` (agm's), and `Lander.RequestManual` takes it (absolute, clean, its last element the
  job's name) instead of running `agm job path`; `Lander.Agm` is gone. An ask without it is
  `approval.failed` (invalid).
- **The routes' homes, and agm's block from the bus** (anfs-gptfs step 4, Q25 with Q33 b;
  anfs-1e99h Q5, Q13, Q14; nothing in production, no compatibility): a route that wakes the
  coordinator is agm's, `agm.routes` beside `agm.coordinator`; `anfsd.routes` are the notify
  routes alone (a `wake:` route there is invalid, saying it is agm's; a notify route in
  `agm.routes` likewise). anfsd reads agm's coordinator and routes from agm's projection on the
  bus, `routes.<host>.<space id>` in any bucket (`agm route apply` publishes it in agm's), never
  from `wsm ls --json`'s `sections.agm`: `space.Discover` and `FromRow` take it (`space.Lookup`,
  `kv.Lookup`); a projection missing, unreadable or of another space loads none of the space's
  routes, one route of status `missing` saying why (failing closed). `anfsd run` reads the rules
  once the bus's state is (`kv.View.WaitReady`, 10 s at most) and again whenever a projection
  changes; `anfsd routes` and `anfsd match` read it once (`kv.Read`, a `kv.Snapshot`), as anfsd's
  own user. `anfsd routes --notify [--json]` lists the notify routes (`Space.NotifyRoutes`, each
  with its status: `anfs bus route list`). A reload asked before the dispatcher runs waits for it.
- **Each tool's directories under anfs** (anfs-vssaf; nothing in production, no link at the old
  path): anfsd's config and state are `$XDG_CONFIG_HOME/anfs/tools/anfsd` and
  `$XDG_STATE_HOME/anfs/tools/anfsd` (`ANFS_CONFIG_HOME`/`ANFS_STATE_HOME` when set), NATS's
  `$XDG_STATE_HOME/anfs/tools/nats` (`config.Paths.NatsState`); the sandbox's secrets rule
  follows. The event log stays `$XDG_STATE_HOME/anfs/events`.
- **`agm job`, and route for rule** (anfs-gptfs part B; anfs-wro23 Q15; nothing in production,
  no alias): a route's `job:` runs `agm job new|path|env` (was `agm work`), the lander asks
  `agm job path` for a job worked in by hand; the jobs are `$XDG_DATA_HOME/anfs/jobs` (`config.Paths.Jobs`, was `Work`);
  `ANFS_JOB` and `ANFS_JOB_SAID` are cut from a run's environment (were `ANFS_WORK*`). The Go
  names follow `anfsd.routes`: `space.Route`, `Space.Routes`, `Dispatcher.Routes`, `routesCmd`,
  `RouteKey`; the run record's, an approval's, a redispatch request's and `anfsd match --json`'s
  field `rule` is `route`. The events' data keep `rule` (the event spec's REGISTRY.md).

- **The inbox is the bus's** (anfs-1e99h; the person: `anfsd inbox` goes, no compatibility):
  `agm message answer` writes `message.answered` and `agm message send --ask` `message.sent`
  (kind approval), consumed by anfsd's durable consumer `anfsd-inbox`
  (`land.InboxConfig`, `Lander.HandleLine`): only this host's lines that no run wrote and whose
  actor is no claim. `anfsd inbox` (answer, ask), `answer.json`, `dismiss.json`,
  `land.WriteAnswer`, `ReadAnswer`, `AnswerFile`, `DismissFile` and `Answer.Pid` are gone;
  `Lander.Answer`, `Lander.Dismiss` (`dismissed.json`, anfsd's), `RequestManual`'s id,
  `Answer.Event`, and the record's `outcome` (`lines`, `failed`: what `agm message answer
  --wait` prints, kept when anfsd settles it; `cmd/anfsd/outcome.go` is `land/report.go`). An
  ask anfsd cannot record is `approval.failed` (reason `invalid`). SIGUSR1 only has the lander
  check what waits.
- **Handlers' declarations from the bus** (anfs-1e99h; anfs-l0jgc Q3): the clock's jobs
  (`meta.schedule`) are a key `handler.<org>.<name>` in an owner's KV bucket (ppm's, published
  at each install and remove), `{"package":"<org>/<name>","schedule":<meta.schedule>}`; anfsd
  asks no tool (`ppm list --meta schedule` is gone, `schedule.Runner.Ppm` with it:
  `Runner.Declared`, `schedule.Declaration`, `Key`, `ParseEntry`). A change on the bus, or
  SIGHUP, steps the clock at once (`Runner.Reload`); while the bus cannot be read the jobs known
  are kept. `TestHandlersFromTheBus`.
- **The pause is the bus's** (anfs-1e99h Q2, Q3): dispatch's pause is a `dispatch.pause` key in
  an owner's KV bucket (one bucket per owner: agm's for `agm pause|resume`, anfsd's own for the
  breaker), never a file. `internal/kv` lists every bucket (again every 10 s and at each
  reconnect) and watches each; the newest pause by its `since` holds, a pause winning a tie.
  anfsd fails closed: until every bucket is read, while NATS is away, with no `dispatch.pause`
  anywhere or one it cannot read, no run starts (what is queued waits). A change wakes the
  scheduler. The flag file (`~/.local/state/anfsd/paused`) is neither read nor written;
  `config.Paths.Paused` and `Supervisor.PauseFile` are gone (`Supervisor.Pause`, a `Pauser`).
  `anfsd migrate` moves an older anfsd's flag into anfsd's bucket, reads it back and says what
  the bus then holds (exit 1 when a newer resume wins); the file stays for the person.
  `TestPauseWhileStoppedHoldsAfterStart` proves a pause written while anfsd is stopped holds
  after its start. The stream's limits are as decided (90 days, 1 GiB, discard old: unchanged).
  `bus.Generation`. dispatch.json gains `paused` (why no run may start; omitted when they may),
  written again at each change, for anfs bus status.

- **No role on the wire** (anfs-5biq8, the person's decision on its leftovers; events 0.52.0
  retires `actorrole`): a run gets no `ANFS_AS`, `run.json` has no `role` or `address`,
  `run.submitted` no `role`, and anfsd's stamp writes `actor`, `actorspace` and `actorrun` only (a
  line's own `actorrole` is dropped, kept in `actorclaimed` in the older form;
  `<actor> as <space id>` for another space). `cloudevent` reads `actorrole` as any extension it
  does not know, `actorspace` stands alone, `actorclaimed` takes `<actor>[ as <space id>]` (the
  older role form still valid); `New` and `Stamp` lose `ActorRole`. `anfsd inbox answer` loses
  `--as SPACEID/ROLE` (a usage error now), `answer.json` its `actorspace` and `actorrole`, and
  `approval.*` events carry the answerer as `actor` only. The footer reads "You are the
  coordinator of space <path>"; a full queue is "<space path>'s queue is full". The event spec's
  examples are vendored again (testdata/spec, events 8c71422).
- **Roles are retired** (anfs-5biq8, decision anfs-wro23): a space has one standing position, its
  coordinator. anfsd reads `agm.coordinator` (one map: `harness`, default claude, `none` for no
  coordinator; `model`, `budget_usd`, `concurrency` 1, `queue` 10, `tools`, `disallowed_tools`;
  agm's `wake`, `window`, `arm` ignored) and refuses `agm.agents` (never read) and a top-level
  `agents:`, both naming `agm.coordinator`; `agent:`, `run:` and `session:` are unknown keys. A
  rule's `wake:` is `coordinator` only ("wake: names the coordinator, a space's one standing
  position (roles are retired)"), invalid in a space with no coordinator; a rule gains `model:`
  and `budget_usd:` over the coordinator's, as its `harness:`, `tools:` and `disallowed_tools:`
  already were (`tools_from` is `rule`, `coordinator` or `default`). Concurrency and queue are the
  coordinator's: one pool of slots per space (`supervise.PoolKey`). A run acts as the coordinator:
  `run.json` `role: coordinator`, `address` and `ANFS_AS` `<space path>/coordinator`, actorrole
  `coordinator`, its footer "You are <space>/coordinator, the space's coordinator doing headless
  work". `anfsd rules` loses its AS column and `--json` its `as`. A merge's space.yml change names
  `agm.coordinator`.
- **The long-running agents are retired** (anfs-5biq8): `agm up`, `agm down`, `agm status` and
  `agm __exec` are gone, and with them `internal/resident` (the supervision, `agent.*` events,
  `~/.local/state/anfsd/agents/`), `ANFSD_AGENTS`, `ANFSD_AGENTS_TICK` and the daily ceiling's
  count of their spend (`Supervisor.OtherSpend`). `ANFSD_AGM` stays (a rule's `job:`). Their
  successor is anfs-t1eky: anfsd starting a headless coordinator on a message.
- **`agm message`, not `anfs inbox`** (anfs-iwpr3): the kernel's inbox moved into agm, so what
  anfsd prints names it: `anfsd inbox`'s errors and hints, `anfsd dispatch`'s `land:` line, a
  run's prompt footer, the outcome lines (`agm message show <id>; agm message answer <id>
  approve`) and a notification's message (`agm message ls --to person`). Text only: the records,
  the paths and the `anfsd inbox` command are unchanged.
- **space.yml by package** (anfs-98gdy): anfsd reads its own block, `anfsd:` (`approvals`,
  `access`, `rules`, `post_merge`, `dispatcher`), and agm's roles, `agm.agents`; nothing else.
  The installed spaces come from `wsm ls --json`'s rows (`sections.anfsd`, `sections.agm`; the
  file is not read, anfs-860hm Q5); `anfsd rules <space.yml>` still reads the files named. The
  old shape is refused, never read: a top-level `agents`, `approvals`, `access`, `rules`,
  `post_merge`, `dispatcher`, `dispatch` or `notify` is a space error naming where it goes and
  `next: wsm migrate <space>`; `dispatch:` and `notify:` in `anfsd:` likewise, and any other key
  there. No `dispatch:`/`as:` reading is left. In `agm.agents.coordinator`, `wake`, `window` and
  `arm` are agm's (ignored) and `harness: none` is no role. `wsm policy ls --json`'s field is
  `anfsd.approvals.<step>`. A merge's space.yml change names a block's keys
  (`anfsd.approvals`). Messages name the new keys (`anfsd.dispatcher: none`,
  `not a role of agm.agents`, `anfsd.post_merge...`).
- **anfsd calls no `anfs bug`** (anfs-tu6kr): the command is gone from the kernel, and its calls
  with it. A post-merge failure is `tests.failed` only (no report filed or noted, no
  `reports.json`; its data loses `report` and `noted`); landing closes no report (an approval
  has no `report`, `close` or `closed`); already-fixed and not-a-bug go to the inbox with the
  agent's reason (no `outcome: closed`; `run.resolved` loses `report`). A dispatched run's footer
  no longer names `anfs bug close`.

- **The report sink is gone, with `anfs bug`** (anfs-tu6kr): the consumer `anfsd-sink-report`
  and `internal/sink` are removed; nothing renders `report.*` events into a report file. Reports
  between spaces come back as `agm message` (anfs-iwpr3). An existing `anfsd-sink-report`
  consumer on a stream is left as it is: `nats consumer rm ANFS anfsd-sink-report` drops it.

- **A hub takes 64 devices at the defaults, not one** (anfs-ytxbm): a staging stream
  (`ANFS_SRC_<device>`) is made at `ANFSD_STAGING_MAX_BYTES` (16MiB; never more than
  `ANFSD_STREAM_MAX_BYTES`), no longer at ANFS's 1GiB. JetStream reserves a stream's size when it
  is made, so at anfs/nats's 2GiB the second device's staging stream was refused ("insufficient
  storage resources available") and the hub's shipper shipped nothing, its own events included.
  An existing hub's staging streams are shrunk at its next ensure. A refusal says what the streams
  reserve and which settings size them (`bus.ErrStorage`).

- **anfsd keeps `agm session watch` running** (anfs-k61py; `internal/sessionwatch`): started with
  anfsd, restarted when it ends (at once after a minute's run, else 5, 10, 30, 60 s), its process
  group ended with anfsd; `session-watch.json` for `anfs bus status`'s `session watch` row,
  `session-watch.log` its output; `ANFSD_WATCH=off` turns it off. So queued `agm send` messages,
  the lifecycle hooks and the cleanup after a bare `hc kill` happen with no watch run by hand.
  Needs anfs/agm 0.51.0-dev.11 (one watch a machine) and anfs/herdr 0.6.1 (a watch never starts
  the core).

- **`anfs report` is `anfs bug`** (anfs-x11ls): the
  post-merge suite `anfs bug new|status|note`, landing `anfs bug close`; the agents' brief says
  `anfs bug close` is the person's. The events keep their type (`report.*`) and the reports their
  ids. Needs the kernel's `anfs bug`: an anfsd before this one gets 64 from each of those calls.

- **A rule's `job:` runs agm** (anfs-x11ls: `anfs work` is `agm work`, jobs being agents' work):
  the supervisor runs `agm work path|new|env` (`Supervisor.Agm`, `ANFSD_AGM`, default `agm`), as
  does `anfsd inbox ask` (`agm work path`; `Lander.Agm`); a rule with a `job:` is `unavailable`
  when `agm` is not on anfsd's PATH (`job: needs agm work ... ppm install anfs/agm`), no longer
  when `anfs-work` is not. The run's footer says `agm work job <job>`; `anfsd match` says `job:
  agm work new ...`. Needs the kernel's anfs/agm with `agm work` (anfs/anfsd depends on it); the
  kernel's `anfs work` is gone. Tests: `internal/testfake`'s `fake-agm` (the jobs; `fake-anfs`
  no longer has them).

- **A run's denials are derived from the commands' grants** (anfs-x11ls): `harness.Denied` was a
  hand list (`anfs install`, `ppm install`, `agm`, ...) that a rename could slip past. It is now
  `harness.Never` (`git push`, `gh`, `sudo`, `launchctl`, `systemctl`, `anfs rpc`) and every
  toolkit command whose grant is not read (`rpc.Table.Writes`: the method table's, every method,
  through anfs's forwarders, every tool's `implode`), less what the rule's `tools:` name. A read
  (`agm ls`, `anfs inbox ls`) is no longer denied; a write a rule does not name now is (`dsm new`
  needs `Bash(dsm new:*)`). Needs the kernel's `__rpctable` with `aliases` (the Tools section's
  forwarders); without it, the forwarders' forms are not denied. A run whose table cannot be read
  fails (`spawn`).

- **Agent lifecycle events; agents outside anfsd's unit** (anfs-1msga): `internal/resident` writes
  `agent.started`, `agent.restarted`, `agent.adopted`, `agent.stopped`, `agent.budget-exceeded`,
  `agent.failed` (crashed) and `agent.waiting` (from `session.json`, the session host's status that
  `agm __exec` writes) in the agent's space, subject the role, actor `anfsd`. On Linux each agent
  runs in a transient scope of its own (`systemd-run --user --scope`): an `anfsd.service` stop or
  restart, under any `KillMode`, leaves it and its session host's server running, and the next
  anfsd adopts it (proved on a Debian 13 VM, systemd 257). `state.json` gains `session` and
  `waiting`.

- **anfsd serves the toolkit API** (anfs-rgori, `internal/rpc`): the wire of the kernel's `anfs
  rpc`, unchanged, from one resident process instead of one `anfs rpc` per connection (launchd's
  inetd socket, systemd's `Accept=yes`). The method table is the CLI's (`anfs __rpctable`:
  rpc.discover's document, each tool's executable, the files whose change makes it stale), loaded
  once and again on a change or SIGHUP; a tool's method whose params map (methods.sh's
  `x-anfs-param`, `x-anfs-option`) under a grant that allows it runs exactly one process, the
  tool with `--json`, its JSON passed through; everything else (the built-ins, a refusal, bad
  params, a malformed line) is `anfs rpc --grant <the connection's>`'s, relayed. Connections are
  kept and serve several requests at once (`ANFSD_RPC_MAX`, 16, runs at once). macOS listens on
  `127.0.0.1:47100` (the token line; `ANFSD_RPC_PORT`, else `$ANFS_STATE_HOME/rpc/port`), Linux on
  systemd's `anfs-rpc{,-write}.socket` (`LISTEN_FDS`, names `rpc-read`, `rpc-write`) or binds
  `rpc.sock`/`rpc-write.sock` when nothing answers there; a place in use is tried again (1, 2,
  then every 5 s; the failure logged when it starts, when it changes and every minute, the
  listening when it comes; `SO_REUSEADDR`: only another listener keeps it off a port). New: `anfsd rpc check`, `anfsd rpc serve [--port|--socket|--stdio]`; settings
  `ANFSD_RPC` (on), `ANFSD_RPC_MAX`, `ANFSD_RPC_PORT`. The kernel's anfs/anfsd hands the socket to
  it (lib/anfs/rpc.sh, resident). ~450 ms less per read.

- **A space's long-running agents** (anfs-1msga, agm): anfsd starts, supervises and stops the
  `agents:` entries with `run: always` that agm declares (`internal/resident`): listed by `agm
  status --json` (`ANFSD_AGM`) at start and on SIGHUP; started by `agm up`'s marker as `agm __exec
  <space>/<role>` (setsid, the runs' env allow-list plus `AGM_AGENT_DIR`, `ANFS_AS`,
  `ANFS_ACTOR=agent:<role>`, `ANFS_SPACE_ID`); stopped by `agm down`'s, the pause flag, its
  `budget_usd` over 24 h of `spend.jsonl`, the daily ceiling (which counts that spend:
  `Supervisor.OtherSpend`), `ANFSD_AGENTS=off` and `dispatcher: none`; a backoff between ends,
  `crashed` after five in ten minutes until `agm up`; adopted after anfsd restarts. State in
  `~/.local/state/anfsd/agents/<space id>/<role>/state.json`. New settings `ANFSD_AGENTS` (on),
  `ANFSD_AGENTS_TICK` (10s), `ANFSD_AGM` (agm). `agents:` takes `agent:`, `run: event|always` and
  `session: interactive|headless`; `harness:` is optional with `agent:`; a rule may not wake a
  `run: always` role. `anfs agent` is `agm` everywhere (`Denied` denies `agm` to a run; the e2e
  test runs `agm run`).

- **The machine scope is `machine` on the wire; `report.created`** (anfs-2l8z9, events 0.51.0,
  vendored in `internal/cloudevent/testdata/spec/`): anfsd writes `/anfs/machine` into
  `events/machine/`, publishes `anfs.machine.<type>`, keys cursors `machine/<YYYY-MM>.jsonl`, and
  calls the scope `machine` everywhere (land, notify, dispatch, podman, recorder, shipper, spool,
  `validate`, `--space machine`); a line whose source is `/<layer>/host` is read as the machine
  scope; a subject `anfs.host.*` is no longer one. `report.filed` is `report.created`; the sink's
  `__sink` kind is `created` (was `filed`). `ANFS_EVENTS*` is `ANFS_EVENT_*` (`ANFS_EVENT_LOG`,
  `ANFS_EVENT_SPOOL`). `validate` checks the severity extension (`severity.value`, events 0.50.0).
- **How the parts talk** (anfs-2l8z9): the kernel's names follow the cut: `anfs_publish` is
  `anfs_event_log` (a tool logs an event; "publish" is the bus's only), `anfs_events_*` is
  `anfs_event_*`, `anfs_callback_emit` is `anfs_callback_invoke`, `organizations.yml` is
  `machine.yml`; comments, README and the e2e test follow (the kernel's library is
  `distro/lib/anfs`). `Denied` adds `anfs source add|remove|set` and `anfs organization
  add|remove|set`. A claude run's `~/.config/anfs` is unwritable (`sandbox.filesystem.denyWrite`,
  Edit/Write/NotebookEdit deny rules); pi and antigravity cannot enforce it (recorded gap). The
  event log's `host` scope is unchanged (wire format).

- **Organisations** (anfs-7ojcd, after anfs-25m4x): a source is `<org>/<label>` everywhere. A
  job's repo whose origin is `$ANFS_SOURCES_HOME/<org>/<label>` is the source `<org>/<label>`
  (`source.updated`'s subject, `anfs report close --source`); the packages it changes install as
  `<org>/<name>` (ppm's `installed/<org>/<name>.yml`). `post_merge:` is keyed by the source's id
  (`{anfs/kernel: [...]}`; a bare label is invalid), its state under
  `post-merge/<org>/<label>/`, a failure filed against `--package <org>/<pkg>`. `job.repos:` takes
  a source's id as well as a label. A run may not run `anfs source update` (was `anfs src
  update`). Needs the kernel with anfs-25m4x; a space's `post_merge: {core: ...}` must be rekeyed.
- **Devices in their own NATS accounts on the hub** (anfs-u8krt, proposal 12, dvm 0.2): nothing
  changes in anfsd's code; the staging stream (`ANFS_SRC_<device>`, delivered under
  `$JS.S.<device>`) and the recorder's consumers by space are what core's nats exports and
  imports between the hub's account and each device's. Needs core's nats with the accounts
  (and a device's `js_ack_fc_v2`) on both ends; the hub's `js_api_reply_v2` is no longer used.
- **Only joins, staged and filtered on the hub** (anfs-u8krt, proposal 8 and the clean cut): a
  hub sources a device only through a staging stream `ANFS_SRC_<device>` (delivered under
  `$JS.S.<device>`, kept for the duplicate window), and its `ANFS` takes the device's spaces from
  there, on the hub: a device that forges a delivery's subject lands nothing in `ANFS`. A source
  without spaces is not sourced; the whole-stream leaf recorder (`anfsd-recorder-<host>`) is
  gone: a host records a hub only by its joins' spaces. Needs core's nats 0.51 (the device's
  permissions, the hub's `js_api_reply_v2`) on both ends.
- **Joins, filtered by space** (anfs-u8krt): link.env's `ANFS_NATS_SOURCE_SPACES` filters a hub's
  sourcing of a leaf to its joins' spaces; `ANFS_NATS_HUBS` runs a recorder per joined hub and
  space (`anfsd-recorder-<host>-<space id>`, inbox prefix `_INBOX.<host>`), so a device takes only
  its joins' spaces.
- The report sink commits a docs store's item with `Dsm-Item: <id>`, not `Chorus-Item:` (dsm reads
  `Dsm-Item:`; `dsm migrate` maps older commits) (anfs-t7toz). runtime reads no trailers.

## v0.50.0

anfs's first lockstep release (anfs-lje1i): anfsd's version is anfs's. Since v0.6.1, the last tag:
v0.7.0 to v0.10.0 below were never tagged, and are this release's notes, summed up here. Needs
core 0.50.0 (`anfs notify`, `anfs bus notify-test`, `anfs agents`'s TOOLS and SPENT, `wsm migrate`).

- **Dispatch on, end to end** (v0.7.0): a rule whose host lacks its program is `unavailable` with
  what to install, not `invalid`; the kill switches (the pause flag, a breaker after
  `ANFSD_BREAKER` failures, a budget per event, the daily ceiling `ANFSD_DAILY_USD`); the trigger's
  trace context reaches the run; `ANFSD_RUN_UNITS=systemd` (Linux, opt-in) runs each as a unit.
- **A run's tools are declared** (v0.8.0): `tools:` and `disallowed_tools:` on a role or a rule;
  **undeclared is read-only** (`Read Grep Glob`: a rule that relied on the old shell and edit
  allows needs `tools:`). Harnesses that cannot be held to a tool set are `unavailable`.
  `dispatch.json` has the 24 h spend.
- **space.yml's top-level keys are resources** (v0.9.0): `rules:` (each `on:` and `wake: <role>`)
  and `approvals:`, at the top level only. `dispatch:` (with `as:`) is still read while a space has
  no `rules:`, with a warning: `wsm migrate` rewrites it. `policy.approvals` is not read.
- **Notifications are core's, off by default** (v0.10.0): a `rules:` entry `{on: <type>, notify:
  person}` is one, and none exist unless a space writes it; delivery is core's `anfs notify`
  (`ANFS_NOTIFY=off` the switch; `ANFSD_NOTIFY_CMD` and the top-level `notify:` are not read,
  warned). The hub, or a host alone, tells of every host's events; a leaf runs no sink.
- The event spec's numbering is anfs's (anfs-io/events 0.50.0, formerly 1.4.0): comments that said
  "spec 1.3.0" say "spec 0.50.0". anfsd vendors the examples of events' former 1.3.0 (commit
  4a59ee0): the `severity` extension (formerly 1.4.0) is not validated by `anfsd validate` yet.

## v0.10.0 (untagged: part of v0.50.0)

Notifications are one core capability (anfs-hgiui step 3, anfs-9i7j): off until a space turns
them on, delivered by core's `anfs notify`. Needs core/anfs 0.49.0 (`anfs notify`) and core/anfsd
0.12.0 (`anfs bus notify-test`, the status row).

- `rules:`'s `- {on: <event type>, notify: person}` is a notification: `on:` as a `wake:` rule's
  (globs, `subject`, `data`, `space`; anfsd's own `run.*` allowed), `name:` optional, `enabled:
  false` off; an invalid one is a warning of the space. None by default: `approval.requested` and
  `run.resolved` are no longer told unless a rule says so. The top-level `notify:` list is not read
  (warned).
- The delivery is `anfs notify --json --from anfsd --group anfs-<scope> -- <title> <message>`:
  terminal-notifier, osascript, notify-send or `ANFS_NOTIFY_CMD` are core's now. `ANFSD_NOTIFY_CMD`
  is not read (warned); `ANFSD_NOTIFY=off` is read for a while (off, warned: `ANFS_NOTIFY=off` is
  the switch). A log line per notification sent, dropped (answered in time, `ANFS_NOTIFY=off`) or
  failed.
- The hub (or a host alone) tells of every host's events, the host named; a leaf runs no sink.
- `notify.test` (core's `anfs bus notify-test`) is delivered at once; `notify.json` has `test` (its
  result) and `rules` (the notify rules loaded).
- `space.Subjects`: the dispatcher's filter set (none covering another, `anfs.>` on an overlap)
  is shared with the notify sink.

## v0.9.0 (untagged: part of v0.50.0)

space.yml's top-level keys are resources (anfs-hgiui, anfs-pvkbg): anfsd's are `rules:` and
`approvals:`. Replaces the untagged v0.8.1 (its `policy.approvals` read is taken back, anfs-jk4ju).

- `approvals:` is read at the top level only; `policy.approvals` is not read (`policy:` goes).
- The dispatch rules are `rules:`: each `on:` (a map as before, or a bare type: `on: report.filed`)
  and `wake: <role>` (was `as:`); every other field as before. `dispatch:` is still read while a
  space has no `rules:`, its rules with `as:`, and the daemon logs `space <path>: dispatch: is now
  rules: (as: is wake:); read for a while (wsm migrate)`; beside `rules:` it is not read, and said.
  `anfsd rules` shows the space's warning on each of its rules. `as:` in `rules:` and `wake:` in
  `dispatch:` are invalid, naming the other.
- A rule with `notify:` and no `wake:` is accepted and not loaded (the notifier's, later); one with
  both is invalid.

## v0.8.0 (untagged: part of v0.50.0)

A run's tools are declared (anfs-f03d, slice 2). Needs core/anfsd 0.11.0 for the TOOLS column of
`anfs agents rules`, SPENT in `anfs agents ls/show` and the spend in `anfs bus status`.

- `tools:` and `disallowed_tools:` on a role or a rule (Claude Code's permission rules; the
  file tools Read, Grep, Glob, Edit, Write, NotebookEdit bare, their paths access:'s and the
  job's; the rule's replace the role's). claude runs with `--tools <names>`, `--allowedTools
  <rules>`, `--disallowedTools`, `--permission-mode manual --permission-prompts none`; the
  settings approve Read on the read paths and Edit/Write on the write paths only when declared.
  **Undeclared is read-only**: `Read Grep Glob`, no shell, no edit (a rule that relied on the
  old `Bash` and Edit/Write allows needs `tools:`). `anfsd rules` has TOOLS; `--json` `tools`,
  `tools_from` (rule, role, default), `disallowed_tools`; `run.json` keeps them.
- No more `--permission-mode dontAsk` (nor `defaultMode` in the settings): with the
  `CLAUDE_CODE_SUBPROCESS_ENV_SCRUB=1` anfsd sets, Claude Code 2.1.3xx forced it back to default
  and warned; manual with no prompt host is the same refusal without the warning. The scrub stays.
- opencode, pi and antigravity rules are `unavailable` (they cannot be held to a tool set):
  anfsd runs no agent without a tool limit.
- `$ANFSD_STATE_HOME/dispatch.json`: the 24 h spend, the working runs' allowances and the
  ceiling, written at start, when a run starts and when one is charged.

## v0.7.0 (untagged: part of v0.50.0)

Dispatch on, end to end (anfs-f03d). Needs core/anfsd 0.9.0 for `anfs agents pause|resume|status`,
the `unavailable` and `pause` rows of `anfs bus status`, and stopping a unit.

- A rule valid in itself whose host lacks a program (its harness on anfsd's PATH, `anfs work` for
  a `job:`) is `unavailable` with what to install, not `invalid`; `anfsd match` says what it would
  do (`unavailable: would submit, but ...`). The log line counts them apart.
- The kill switches (`supervise/guard.go`): the pause flag (`$ANFSD_STATE_HOME/paused`), a
  breaker after `ANFSD_BREAKER` (3) failures in a row that writes it, the budget per event (runs'
  costs summed per trigger event; `run.rejected reason=budget`; the rest as `--max-budget-usd`),
  and the daily ceiling `ANFSD_DAILY_USD` (20). `run.json` keeps `cost_usd`, `cost_estimated`,
  `budget_left`, `out_from`; `run.completed` and `run.failed` carry `spent_usd`.
- The trigger event's `traceparent` and `tracestate` reach the run as `TRACEPARENT` and
  `TRACESTATE`.
- `ANFSD_RUN_UNITS=systemd` (Linux; opt-in, not yet run on a host): a run as the transient unit
  `anfs-run-<run id>.service` through `systemd-run --user --wait` (`supervise/units.go`); timeouts
  through `systemctl --user kill`. testfake has a fake `systemd-run` and `systemctl`.

## v0.6.1

v0.6.0 as released: its tag's build failed a flaky test (TestLeafSourcing waited 15 s for the hub to
source a restarted leaf; now 45 s). No change to anfsd.

## v0.6.0

The report sink writes chorus format-2 items (anfs-yanr). Since v0.5.0 (f7b360b).

- The report sink writes into a chorus project (format 2) as items: when ANFS_REPORT_TO's file is
  in one, core's `anfs report __sink` makes or updates the report's item and says so with an
  `item` line; anfsd adds a new item and commits it path-limited, its message named by the item
  and carrying `Chorus-Item: <id>`. Needs core/anfs with the item render (anfs-yanr); an older
  core keeps rendering the file.
- On a hub, the report sink hands another host's `report.*` to `__sink` (`Sink.Role`, link.env's
  role), so the one host that writes into the project writes a leaf's report too; elsewhere it is
  acked as before. `__sink` runs with `ANFS_HOST` set to anfsd's host.

## v0.5.0

Everything since v0.4.0 (0cef342). Spec: anfs-io/events 1.3.0 (vendored; was 1.0.0).

### Landing and the inbox (agents/04a)

- A dispatch rule's `land:` steps (merge, install, push) become approvals, with `approvals:`
  (`person` or `auto` per step) and `verify:` in `space.yml`. `anfsd rules` and `anfsd match`
  show them.
- The lander performs merge, install and push with fixed argv, once an approval is answered,
  only through the inbox path (`anfsd inbox`; refused inside a run). The policy in force is kept
  per space; requests expire and survive a restart.
- A run may not use `anfs inbox`, and cannot read the toolkit API's tokens.
- Inbox feedback: an answer's outcome is on the record; `anfsd inbox answer --wait` says what it
  led to, and `anfsd inbox request --space` shows a request's events in its space.

### The inbox's summary (agents/06b)

- `~/.local/state/anfsd/inbox/summary.json`: what waits on the person per space, rewritten half a
  second after any approval or run record is saved. stack/claude's adapter reads it.
- A space with `coordinator: claude` still dispatches runs with `--setting-sources=`.

### OS notifications (agents/06c)

- The notify sink, the consumer `anfsd-notify`: an OS notification for an `approval.requested` to
  the person and each type of a space's `notify:` (default: `approval.requested`,
  `run.resolved`). A 10 s window per space drops what was answered meanwhile; at most one a minute
  per space.
- The notifier runs with a fixed argv, never a shell: `ANFSD_NOTIFY_CMD`, else
  `terminal-notifier` or `osascript` on macOS, `notify-send` on Linux. `ANFSD_NOTIFY=off` turns it
  off; `notify.json` holds its state for `anfs bus status`.

### Outcomes

- Every run's outcome is handled from the agent's verdict line (`VERDICT: fixed | already-fixed |
  not-a-bug | needs-decision`): fixed goes on to `verify:` and the approvals; a failed `verify:` is
  redispatched once by anfsd; already-fixed and not-a-bug close the report; the rest go to the
  inbox.
- Each outcome is a `run.resolved` event, notified by default.
- A redispatch request's `note:` is appended to the new run's prompt. A dispatched agent may not
  run `anfs report close` or `reopen`.
- The report sink commits what it writes (`anfs report __sink`'s rendered lines): a path-limited
  `git commit --only --no-verify`, never pushed, skipped while the repo is busy and named in the
  next write's commit.

### The full suite after a merge (post-merge)

- A space's `post_merge: {<source>: [argv...]}` runs that source's suite each time its main moves
  (`source.updated`): in a scratch `clone --shared` of the commit, with a temp HOME and every
  `XDG_*`; one running and one queued per source.
- The outcome is `tests.passed` or `tests.failed`. A failure files `anfs report new` as anfsd, or
  notes an open report for the same tests. State is in `~/.local/state/anfsd/post-merge/`.

### Several hosts, one bus (remote-agents/03, spec 1.3.0)

- The `host` extension on anfsd's own events: `ANFS_HOST`, else link.env's host, else its
  JetStream domain, else the OS's short host name. `Parse` checks `host.form`.
- core/nats's `link.env` (alone, hub, leaf) is read. A hub's `ANFS` sources each leaf's through
  its JetStream domain (a star: nothing loops); a leaf records the hub's `ANFS` with the durable
  consumer `anfsd-recorder-<host>` on the hub, so it catches up after a sleep.
- Only this host's events act: dispatch, the report sink and the notify sink skip events another
  host wrote (the recorder records them all).
- Notifications have one owner per event type: anfsd's notify sink for `approval.requested`,
  `run.resolved` and a space's `notify:` types, on the host that wrote them; stack/chorus's
  `chorus-notify` for `report.filed`, `report.closed` and `site.failed` from every host (README,
  "Several hosts, one bus").

### Docs

- Comments and README: core's writer is `anfs_publish` (ADR anfs-001 step 2).

### Upgrading

- core/anfsd pins v0.5.0 (`packages/anfsd/pins.yml`). A host on a hub or leaf needs core/nats 0.3.0
  for `link.env`; alone, nothing changes.
- A host on anfsd v0.4.0 writes no `host`; a hub treats such events as its own. Upgrade every
  host of a bus.
