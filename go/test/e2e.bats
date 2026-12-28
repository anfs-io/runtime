#!/usr/bin/env bats
# anfsd end to end: the real nats-server (the version anfs/nats pins) on a random port in a temp
# dir, with the users anfs/nats renders, anfsd built from this tree, and a temp HOME holding a
# spool of fixture lines. Every line is in the stream ANFS once; kill -9 anfsd, append, restart:
# still once each. A dispatch rule (02b) with the fake harness (internal/testfake: never a real
# one) and a fake anfs and agm on PATH (wsm's and agm's projections on the bus): one report.created line in the spool is a run, its
# run.submitted, run.working and run.completed in the stream. The fake podman (internal/testfake:
# never the real one) printing a recorded container start: container.started in the stream on
# anfs.machine.anfs.container.started. A run's own events (02d): the fake harness emits into
# $ANFS_EVENT_SPOOL_DIR through the kernel's anfs_event_log when ANFS_CORE_LIB names a kernel checkout's lib/anfs
# (else a printf'd line), and they reach the stream stamped with the run's identity; a forged
# actor arrives with actorclaimed; the run's environment lacks what anfsd's had (SSH_AUTH_SOCK,
# GH_TOKEN). The dispatch test also checks the trigger's TRACEPARENT in the run's environment and,
# with ANFS_CORE_LIB, the kernel's agm session ls --headless, show and logs on the run (anfs-f03d). The recorder (05b): cnfs's direct publish, as anfs/nats's layer user, lands in
# <scope>/<YYYY-MM>.bus.jsonl, the spool's lines do not. The other tests turn podman off (ANFS_ANFSD_PODMAN=off), so a Linux
# host's /usr/bin/podman is never run; the only anfs on its PATH is the fake one and every one says ANFS_NOTIFY=off, so
# the notify sink never runs a real notifier. Skipped, saying so, when nats-server or the nats CLI is not
# on PATH.
# Run: bats go/test/e2e.bats </dev/null   (from the repo's root; CI puts the pinned binaries on PATH)

bats_require_minimum_version 1.5.0

setup_file() {
  command -v nats-server >/dev/null && command -v nats >/dev/null || return 0
  ROOT="$(cd "$BATS_TEST_DIRNAME/.." && pwd)"
  export ANFSD="$BATS_FILE_TMPDIR/anfsd"
  (cd "$ROOT" && go build -o "$ANFSD" ./cmd/anfsd)
}

setup() {
  command -v nats-server >/dev/null || skip "no nats-server on PATH (the pinned v2.15.1: anfs/nats's pins.yml)"
  command -v nats >/dev/null || skip "no nats CLI on PATH (the pinned v0.5.0: anfs/nats's pins.yml)"
  export HOME="$BATS_TEST_TMPDIR/home"
  unset XDG_CONFIG_HOME XDG_STATE_HOME XDG_DATA_HOME XDG_CACHE_HOME
  NS="$HOME/.local/state/anfs/tools/nats"
  EV="$HOME/.local/state/anfs/events"
  mkdir -p "$NS/users" "$NS/jetstream" "$EV/machine" "$EV/abcde23456" "$BATS_TEST_TMPDIR/ports"
  chmod 700 "$NS"
  printf 'anfsdpw\n' > "$NS/users/anfsd"
  printf 'adminpw\n' > "$NS/users/admin"
  cat > "$NS/server.conf" <<CONF
port: -1
host: 127.0.0.1
server_name: e2e
jetstream { store_dir: "$NS/jetstream" }
authorization {
  users: [
    {user: anfsd, password: anfsdpw}
    {user: admin, password: adminpw}
    {
      user: cnfs, password: cnfspw
      permissions: {
        subscribe: {allow: ["anfs.>", "_INBOX.>"]}
        publish: {allow: ["anfs.*.cnfs.>", "\$JS.API.INFO", "\$JS.API.STREAM.INFO.ANFS", "\$JS.API.CONSUMER.*.ANFS.>",
          "\$JS.API.CONSUMER.DURABLE.CREATE.ANFS.>", "\$JS.API.CONSUMER.MSG.NEXT.ANFS.>", "\$JS.ACK.ANFS.>"]}
      }
    }
  ]
}
CONF
  nats-server -c "$NS/server.conf" --ports_file_dir "$BATS_TEST_TMPDIR/ports" 2>"$BATS_TEST_TMPDIR/nats.log" &
  NATS_PID=$!
  local i url=""
  for i in $(seq 50); do
    f=("$BATS_TEST_TMPDIR"/ports/*.ports)
    [[ -s "${f[0]}" ]] && url=$(yq -p json -oy -r '.nats[0]' "${f[0]}") && [[ "$url" == nats://* ]] && break
    sleep 0.1
  done
  [[ "$url" == nats://* ]] || { cat "$BATS_TEST_TMPDIR/nats.log"; false; }
  echo "${url##*:}" > "$NS/port"
  export NATS_URL="$url" NATS_USER=admin NATS_PASSWORD=adminpw
  # dispatch fails closed without a pause key on the bus (anfs-1e99h): agm dispatch resume's, an hour ago
  nats kv add agm --history=1 >/dev/null
  nats kv add wsm --history=1 >/dev/null
  nats kv put agm dispatch.pause "{\"paused\":false,\"since\":\"$(date -u -v-1H +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ)\",\"by\":\"shell:e2e\"}" >/dev/null
  ANFSD_PID=""
}

teardown() {
  [[ -z "${ANFSD_PID:-}" ]] || kill "$ANFSD_PID" 2>/dev/null || true
  [[ -z "${NATS_PID:-}" ]] || { kill "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; } || true
}

# This host's name as anfsd makes it (config.Host: no ANFS_HOST, the OS's name's first label,
# lower-cased, other characters -), agm's projection of a space's coordinator and routes on the
# bus as agm route apply publishes it (anfs-1e99h Q5): routes_put <id> <space> <agm block JSON>
e2e_host() {
  local h
  h=$(hostname); h="${h%%.*}"; h=$(tr 'A-Z' 'a-z' <<< "$h" | sed 's/[^a-z0-9-]/-/g; s/^-*//; s/-*$//')
  echo "${h:0:63}"
}
routes_put() {
  nats kv put agm "routes.$(e2e_host).$1" "{\"space\":\"$2\",\"id\":\"$1\",\"host\":\"$(e2e_host)\",\"published\":\"2026-12-28T00:00:00Z\",\"agm\":$3}" >/dev/null
}
# wsm's projection of this host's spaces as wsm projection apply publishes it (anfs-1e99h Q6):
# spaces_put [<id> <space> <dir> <sections JSON>]: the space's key (its row as wsm ls --json has
# it: its blocks as sections), then the list of this host's spaces (it alone; none: empty)
spaces_put() {
  local h list="[]"
  h=$(e2e_host)
  if (( $# )); then
    nats kv put wsm "space.$h.$1" "{\"space\":\"$2\",\"id\":\"$1\",\"host\":\"$h\",\"published\":\"2026-12-28T00:00:00Z\",\"status\":\"ok\",\"dir\":\"$3\",\"sections\":$4,\"policies\":[]}" >/dev/null
    list="[{\"space\":\"$2\",\"id\":\"$1\"}]"
  fi
  nats kv put wsm "spaces.$h" "{\"host\":\"$h\",\"published\":\"2026-12-28T00:00:00Z\",\"spaces\":$list}" >/dev/null
}

# A valid line of the profile with id ...-<n> (UUIDv7: version 7, variant 10)
line() {
  local scope="$1" n="$2" src="/anfs/machine"
  [[ "$scope" == machine ]] || src="/anfs/spaces/$scope"
  printf '{"specversion":"1.0","id":"01a169de-e9bb-7000-8000-%012x","source":"%s","type":"io.anfs.report.created","subject":"r-%d","time":"2026-10-23T17:46:18.939Z","datacontenttype":"application/json","actor":"shell:e2e","anfsv":1,"data":{"n":"%d"}}\n' \
    "$n" "$src" "$n" "$n"
}

# Now, to the second, for a line written now: T the time attribute, M its month, P the id's first
# 13 characters (its milliseconds: the profile's time.id)
now() {
  local s
  s=$(date -u +%s)
  T=$(date -u -r "$s" +%Y-%m-%dT%H:%M:%S.000Z 2>/dev/null || date -u -d "@$s" +%Y-%m-%dT%H:%M:%S.000Z)
  M=${T:0:7}
  P=$(printf '%08x-%04x' $(( s * 1000 >> 16 )) $(( s * 1000 & 65535 )))
}

spool() {
  local scope="$1" from="$2" to="$3" i
  for (( i = from; i <= to; i++ )); do line "$scope" "$i" >> "$EV/$scope/2026-10.jsonl"; done
}

# anfsd with the system's PATH only: no wsm, anfs or harness of the person's is ever run; podman off
start_anfsd() {
  ANFS_ANFSD_PODMAN=off ANFS_NOTIFY=off PATH=/usr/bin:/bin "$ANFSD" run 2>>"$BATS_TEST_TMPDIR/anfsd.log" &
  ANFSD_PID=$!
}

msgs() { nats stream info ANFS --json 2>/dev/null | yq -p json -oy -r '.state.messages'; }

wait_msgs() {
  local i
  for i in $(seq 100); do
    [[ "$(msgs)" == "$1" ]] && return 0
    sleep 0.1
  done
  echo "messages: $(msgs), wanted $1"; cat "$BATS_TEST_TMPDIR/anfsd.log"
  return 1
}

# Every message's Nats-Msg-Id, one per line, sorted
ids() {
  local n seq
  n=$(msgs)
  for (( seq = 1; seq <= n; seq++ )); do
    nats stream get ANFS "$seq" --json | yq -p json -oy -r '.hdrs' | base64 --decode | tr -d '\r' | sed -n 's/^Nats-Msg-Id: //p'
  done | sort
}

@test "every spooled line is in the stream once, on anfs.<scope>.<type>, with its id" {
  spool machine 1 20
  spool abcde23456 21 25
  printf 'not an event\n' >> "$EV/machine/2026-10.jsonl"
  start_anfsd
  wait_msgs 25
  run ids
  [ "$(printf '%s\n' "$output" | sort -u | wc -l | tr -d ' ')" = 25 ]
  [ "$(printf '%s\n' "$output" | head -1)" = "01a169de-e9bb-7000-8000-000000000001" ]
  run nats stream subjects ANFS --json
  [[ "$output" == *'"anfs.machine.anfs.report.created": 20'* ]]
  [[ "$output" == *'"anfs.abcde23456.anfs.report.created": 5'* ]]
  grep -q 'not shipped, not an event: machine/2026-10.jsonl at byte' "$BATS_TEST_TMPDIR/anfsd.log"
  [ "$(cat "$HOME/.local/state/anfs/tools/anfsd/anfsd.pid")" = "$ANFSD_PID" ]
  # the stream as anfs/nats's settings make it
  run nats stream info ANFS --json
  [ "$(yq -p json -oy -r '.config.max_age' <<< "$output")" = 7776000000000000 ]
  [ "$(yq -p json -oy -r '.config.max_bytes' <<< "$output")" = 1073741824 ]
  [ "$(yq -p json -oy -r '.config.duplicate_window' <<< "$output")" = 86400000000000 ]
}

@test "the recorder: cnfs's direct publish is in <scope>/<month>.bus.jsonl once; the spool's lines are not; anfs's subjects are refused to cnfs" {
  spool machine 1 3
  start_anfsd
  wait_msgs 3
  local ex="$BATS_TEST_DIRNAME/../internal/cloudevent/testdata/spec/examples/valid" body id
  body=$(< "$ex/cnfs-partitia-report-filed.jsonl")
  id=$(yq -p json -oy -r '.id' <<< "$body")
  for i in 1 2; do
    nats --user cnfs --password cnfspw pub -J -H "Nats-Msg-Id:$id" -H "Content-Type:application/cloudevents+json" \
      anfs.m2vq7cfr4k.cnfs.partitia.report.filed --force-stdin <<< "$body" >/dev/null
  done
  run nats --user cnfs --password cnfspw pub -J anfs.abcde23456.anfs.report.created '{}'
  [ "$status" -ne 0 ]
  wait_msgs 4
  local rec="$EV/m2vq7cfr4k/2026-10.bus.jsonl"
  for i in $(seq 50); do [[ -s "$rec" ]] && break; sleep 0.1; done
  [ "$(cat "$rec")" = "$body" ] || { cat "$rec"; cat "$BATS_TEST_TMPDIR/anfsd.log"; false; }
  # the spool's own lines: known, never recorded
  sleep 0.5
  [ ! -e "$EV/machine/2026-10.bus.jsonl" ]
  run nats consumer info ANFS anfsd-recorder --json
  [ "$(yq -p json -oy -r '.ack_floor.stream_seq' <<< "$output")" = 4 ]
  [ "$(yq -p json -oy -r '.config.deliver_policy' <<< "$output")" = all ]
  # the stream refuses a body over 4095 bytes with the two headers
  [ "$(nats stream info ANFS --json | yq -p json -oy -r '.config.max_msg_size')" = 4202 ]
}

@test "kill -9, append, restart: still once each" {
  spool machine 1 30
  start_anfsd
  wait_msgs 30
  kill -9 "$ANFSD_PID"
  wait "$ANFSD_PID" 2>/dev/null || true
  spool machine 31 40
  # a crash between an ack and the cursor's write: the cursor behind, some lines sent again
  printf '{"machine/2026-10.jsonl":0}\n' > "$HOME/.local/state/anfs/tools/anfsd/cursors.json"
  start_anfsd
  wait_msgs 40
  sleep 1
  [ "$(msgs)" = 40 ]
  run ids
  [ "$(printf '%s\n' "$output" | sort -u | wc -l | tr -d ' ')" = 40 ]
}

@test "SIGTERM: exit 0, the cursors at the end of the files, the pid file gone" {
  spool machine 1 5
  start_anfsd
  wait_msgs 5
  kill -TERM "$ANFSD_PID"
  local rc=0
  wait "$ANFSD_PID" || rc=$?
  [ "$rc" -eq 0 ]
  ANFSD_PID=""
  [ "$(cat "$HOME/.local/state/anfs/tools/anfsd/cursors.json")" = "{\"machine/2026-10.jsonl\":$(wc -c < "$EV/machine/2026-10.jsonl" | tr -d ' ')}" ]
  [ ! -e "$HOME/.local/state/anfs/tools/anfsd/anfsd.pid" ]
}

@test "dispatch: a report.created line in the spool is a run, its run.* in the stream" {
  local fakes="$BATS_TEST_DIRNAME/../internal/testfake/testdata" bin="$BATS_TEST_TMPDIR/bin" sp="$HOME/spaces/anfs"
  mkdir -p "$bin" "$sp/prompts" "$BATS_TEST_TMPDIR/log" "$BATS_TEST_TMPDIR/ctl" "$BATS_TEST_TMPDIR/jobs"
  ln -s "$fakes/fake-harness" "$bin/claude"
  ln -s "$fakes/fake-anfs" "$bin/anfs"
  ln -s "$fakes/fake-agm" "$bin/agm"
  # wsm's projection: the space's row, its blocks (anfsd's, agm's) as sections, as wsm makes them
  spaces_put abcde23456 anfs-dev "$sp" '{"agm":{"coordinator":{"harness":"claude"}}}'
  routes_put abcde23456 anfs-dev '{"coordinator":{"harness":"claude"},"routes":[{"name":"fix-core-report","on":{"type":"report.created","data":{"to":"file","package":"anfs/*"}},"wake":"coordinator","job":{"name":"fix-{{subject}}","repos":["core"]},"prompt_file":"prompts/report-created.md"}]}'
  cat > "$sp/space.yml" <<YML
id: abcde23456
agm:
  coordinator: {harness: claude}
  routes:
    - name: fix-core-report
      on: {type: report.created, data: {to: file, package: "anfs/*"}}
      wake: coordinator
      job: {name: "fix-{{subject}}", repos: [core]}
      prompt_file: prompts/report-created.md
YML
  echo 'Fix {{subject}}.' > "$sp/prompts/report-created.md"
  : > "$BATS_TEST_TMPDIR/ctl/commit"
  # the fakes keep their records beside HOME (log/, ctl/, work/: FAKE_* do not pass a run's
  # allow-list); anfsd's PATH holds only the fakes and the system
  GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 ANFS_ANFSD_PODMAN=off ANFS_NOTIFY=off PATH="$bin:/usr/bin:/bin" \
    "$ANFSD" run 2>>"$BATS_TEST_TMPDIR/anfsd.log" &
  ANFSD_PID=$!
  local i
  for i in $(seq 100); do
    nats consumer info ANFS anfsd-dispatch --json >/dev/null 2>&1 && break
    sleep 0.1
  done
  now
  printf '{"specversion":"1.0","id":"%s-7000-8000-%012x","source":"/anfs/spaces/abcde23456","type":"io.anfs.report.created","subject":"r-20261023-9","time":"%s","datacontenttype":"application/json","actor":"shell:e2e","traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01","anfsv":1,"data":{"package":"anfs/pcm","title":"t","to":"file"}}\n' \
    "$P" 99 "$T" >> "$EV/abcde23456/$M.jsonl"
  for i in $(seq 150); do
    [[ "$(nats stream subjects ANFS --json 2>/dev/null)" == *'"anfs.abcde23456.anfs.run.completed": 1'* ]] && break
    sleep 0.2
  done
  run nats stream subjects ANFS --json
  [[ "$output" == *'"anfs.abcde23456.anfs.run.submitted": 1'* ]] || { cat "$BATS_TEST_TMPDIR/anfsd.log"; false; }
  [[ "$output" == *'"anfs.abcde23456.anfs.run.working": 1'* ]]
  [[ "$output" == *'"anfs.abcde23456.anfs.run.completed": 1'* ]]
  # the fake harness ran in the job with its actor; the commit counted
  grep -q '^ANFS_ACTOR=claude:' "$BATS_TEST_TMPDIR"/log/claude.*/env
  ! grep -q '^ANFS_AS=' "$BATS_TEST_TMPDIR"/log/claude.*/env
  grep -q 'job new fix-r-20261023-9 core' "$BATS_TEST_TMPDIR/log/agm.log"
  run nats stream get ANFS --last-for anfs.abcde23456.anfs.run.completed --json
  [[ "$(yq -p json -oy -r '.data' <<< "$output" | base64 --decode)" == *'"commits":"core:1"'* ]]
  # the trigger's trace context reached the run (anfs-f03d)
  grep -q '^TRACEPARENT=00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01$' "$BATS_TEST_TMPDIR"/log/claude.*/env
  # agm (the kernel's, when ANFS_CORE_LIB names a checkout's lib/anfs) shows the run from its
  # record: ls, show, logs (rendered by this anfsd)
  [[ -n "${ANFS_CORE_LIB:-}" ]] || return 0
  local core="${ANFS_CORE_LIB%/distro/lib/anfs}" id sys="$BATS_TEST_TMPDIR/sys"
  mkdir -p "$HOME/.local/lib/anfs.d" "$HOME/.config/anfs" "$HOME/.config/anfs/tools/anfsd" "$sys"
  ln -s "$ANFS_CORE_LIB" "$HOME/.local/lib/anfs"
  ln -s "$core/packages/nats/home/.local/lib/anfs.d/nats" "$HOME/.local/lib/anfs.d/nats"
  : > "$HOME/.config/anfs/system.list"
  printf 'ANFS_ANFSD_BIN=%s\n' "$ANFSD" > "$HOME/.config/anfs/tools/anfsd/anfsd.local.env"
  ln -s "$(command -v yq)" "$sys/yq"; ln -s "$(command -v bash)" "$sys/bash"; ln -s "$(command -v perl)" "$sys/perl"
  id=$(basename "$(ls -d "$HOME"/.local/state/anfs/tools/anfsd/runs/*/ | head -1)")
  agents() { ANFS_LOG=off ANFS_EVENT_LOG=off _ANFS_TABLE=tsv PATH="$sys:/usr/bin:/bin" "$core/packages/agm/home/.local/bin/agm" run "$@" </dev/null; }
  run agents ls --all
  [ "$status" -eq 0 ] && [[ "$output" == *"${id: -8}"*completed*fix-core-report*coordinator*anfs-dev*claude*fix-r-20261023-9* ]] || { echo "$output"; false; }
  run agents show "${id: -8}"
  [ "$status" -eq 0 ] && [[ "$output" == *"$id"* && "$output" == *completed* && "$output" == *r-20261023-9* ]] || { echo "$output"; false; }
  run agents logs "$id"
  [ "$status" -eq 0 ] && [[ "$output" == *"working on it"* ]] || { echo "$output"; false; }
}

# Every message's data (the event), one per line
stream_events() {
  local n seq
  n=$(msgs)
  for (( seq = 1; seq <= n; seq++ )); do
    nats stream get ANFS "$seq" --json | yq -p json -oy -r '.data' | base64 --decode
    echo
  done
}

@test "a run's own events: stamped with its identity on the bus; a forged actor marked; its environment the allow-list" {
  local fakes="$BATS_TEST_DIRNAME/../internal/testfake/testdata" bin="$BATS_TEST_TMPDIR/bin" sp="$HOME/spaces/anfs" i
  mkdir -p "$bin" "$sp" "$BATS_TEST_TMPDIR/log" "$BATS_TEST_TMPDIR/ctl" "$BATS_TEST_TMPDIR/jobs"
  ln -s "$fakes/fake-harness" "$bin/claude"
  ln -s "$fakes/fake-anfs" "$bin/anfs"
  ln -s "$(command -v bash)" "$bin/bash"     # the kernel's lib needs bash 5; nothing else of the person's
  # wsm's projection: the space's row, its blocks (anfsd's, agm's) as sections, as wsm makes them
  spaces_put abcde23456 anfs-dev "$sp" '{"agm":{"coordinator":{"harness":"claude","concurrency":3}}}'
  routes_put abcde23456 anfs-dev '{"coordinator":{"harness":"claude","concurrency":3},"routes":[{"name":"on-report","on":{"type":"report.created"},"wake":"coordinator","job":"none","prompt":"Look at {{subject}}."}]}'
  cat > "$sp/space.yml" <<YML
id: abcde23456
agm:
  coordinator: {harness: claude, concurrency: 3}
  routes:
    - name: on-report
      on: {type: report.created}
      wake: coordinator
      job: none
      prompt: 'Look at {{subject}}.'
YML
  local how=printf
  if [[ -n "${ANFS_CORE_LIB:-}" ]]; then
    how=anfs_event_log
    mkdir -p "$HOME/.local/lib"
    ln -s "$ANFS_CORE_LIB" "$HOME/.local/lib/anfs"
  fi
  # by the trigger's subject: -1 emits as itself, -2 as the person, -3 prints its environment
  cat > "$BATS_TEST_TMPDIR/ctl/script" <<SH
subj=\$(sed -n 's/.*"subject":"\([^"]*\)".*/\1/p' "\$ANFS_EVENT_FILE")
emit() {
  if [ $how = anfs_event_log ]; then
    bash -c 'source "\$HOME/.local/lib/anfs/paths.sh"; source "\$_ANFS_LIB_DIR/log.sh"; source "\$_ANFS_LIB_DIR/events.sh"; anfs_event_log report.closed "\$1" to=file' _ "\$subj"
  else
    mkdir -p "\$ANFS_EVENT_SPOOL_DIR/abcde23456"
    s=\$(date -u +%s)
    t=\$(date -u -r "\$s" +%Y-%m-%dT%H:%M:%S.000Z 2>/dev/null || date -u -d "@\$s" +%Y-%m-%dT%H:%M:%S.000Z)
    p=\$(printf '%08x-%04x' \$(( s * 1000 / 65536 )) \$(( s * 1000 % 65536 )))
    printf '{"specversion":"1.0","id":"%s-7000-8000-%012d","source":"/anfs/spaces/abcde23456","type":"io.anfs.report.closed","subject":"%s","time":"%s","datacontenttype":"application/json","actor":"%s","anfsv":1,"data":{"to":"file"}}\n' \
      "\$p" "\${subj##*-}" "\$subj" "\$t" "\$ANFS_ACTOR" >> "\$ANFS_EVENT_SPOOL_DIR/abcde23456/\$(echo "\$t" | cut -c1-7).jsonl"
  fi
}
case "\$subj" in
  *-1) emit ;;
  *-2) ANFS_ACTOR=shell:person emit ;;
  *-3) env > "\$_FAKE_LOG/run-env" ;;
esac
SH
  echo script > "$BATS_TEST_TMPDIR/ctl/mode"
  SSH_AUTH_SOCK=/tmp/agent.sock GH_TOKEN=gh-secret ANTHROPIC_API_KEY=sk-test ANFS_ANFSD_PODMAN=off ANFS_NOTIFY=off PATH="$bin:/usr/bin:/bin" \
    "$ANFSD" run 2>>"$BATS_TEST_TMPDIR/anfsd.log" &
  ANFSD_PID=$!
  for i in $(seq 100); do
    nats consumer info ANFS anfsd-dispatch --json >/dev/null 2>&1 && break
    sleep 0.1
  done
  now
  for i in 1 2 3; do
    printf '{"specversion":"1.0","id":"%s-7000-8000-%012x","source":"/anfs/spaces/abcde23456","type":"io.anfs.report.created","subject":"r-20261024-%d","time":"%s","datacontenttype":"application/json","actor":"shell:e2e","anfsv":1,"data":{"to":"file"}}\n' \
      "$P" "$(( 90 + i ))" "$i" "$T" >> "$EV/abcde23456/$M.jsonl"
  done
  for i in $(seq 150); do
    [[ "$(nats stream subjects ANFS --json 2>/dev/null)" == *'"anfs.abcde23456.anfs.run.completed": 3'* ]] && break
    sleep 0.2
  done
  run nats stream subjects ANFS --json
  [[ "$output" == *'"anfs.abcde23456.anfs.run.completed": 3'* ]] || { cat "$BATS_TEST_TMPDIR/anfsd.log"; false; }
  [[ "$output" == *'"anfs.abcde23456.anfs.report.closed": 2'* ]] || { echo "$output"; cat "$BATS_TEST_TMPDIR/anfsd.log"; false; }
  local evs honest forged
  evs=$(stream_events)
  honest=$(grep '"io.anfs.report.closed"' <<< "$evs" | grep '"subject":"r-20261024-1"')
  forged=$(grep '"io.anfs.report.closed"' <<< "$evs" | grep '"subject":"r-20261024-2"')
  # stamped: the run's actor, its space, actorrun; no role (anfs-5biq8), no claim
  [[ "$(yq -p json -oy -r '.actor' <<< "$honest")" == claude:???????? ]] || { echo "$honest"; false; }
  [ "$(yq -p json -oy -r '.actorspace + " " + (has("actorrole") | tostring)' <<< "$honest")" = "abcde23456 false" ]
  [[ "$(yq -p json -oy -r '.actorrun' <<< "$honest")" == *"$(yq -p json -oy -r '.actor' <<< "$honest" | cut -d: -f2)" ]]
  [ "$(yq -p json -oy -r '.actorclaimed // "none"' <<< "$honest")" = none ]
  # forged: the stamp is the identity, the claim kept
  [[ "$(yq -p json -oy -r '.actor' <<< "$forged")" == claude:???????? ]]
  [[ -n "$(yq -p json -oy -r '.actorrun' <<< "$forged")" ]]
  [ "$(yq -p json -oy -r '.actorclaimed' <<< "$forged")" = "shell:person" ] || { echo "$forged"; false; }
  echo "emitted with: $how" >&3
  # the third run's environment: none of anfsd's secrets, its own spool, claude's key (claude only)
  local envf="$BATS_TEST_TMPDIR/log/run-env"
  [ -f "$envf" ]
  ! grep -q '^SSH_AUTH_SOCK=' "$envf"
  ! grep -q '^GH_TOKEN=' "$envf"
  ! grep -q '^ANFS_AS=' "$envf"
  grep -q '^ANFS_EVENT_SPOOL_DIR=.*/runs/.*/events$' "$envf"
  grep -q '^GIT_TERMINAL_PROMPT=0$' "$envf"
}

@test "podman: a container started is container.started in the stream, on anfs.machine.anfs.container.started" {
  local fakes="$BATS_TEST_DIRNAME/../internal/testfake/testdata" bin="$BATS_TEST_TMPDIR/bin" i
  mkdir -p "$bin" "$BATS_TEST_TMPDIR/flog" "$BATS_TEST_TMPDIR/fctl"
  ln -s "$fakes/fake-podman" "$bin/podman"
  spaces_put
  echo "run forever" > "$BATS_TEST_TMPDIR/fctl/podman"
  # the recorded glitchtip lifecycle: its start, and the noise around it
  grep '"Name":"glitchtip_web_1"' "$BATS_TEST_DIRNAME/../internal/podman/testdata/events.jsonl" > "$BATS_TEST_TMPDIR/fctl/podman.lines"
  ANFS_NOTIFY=off _FAKE_LOG="$BATS_TEST_TMPDIR/flog" _FAKE_CTL="$BATS_TEST_TMPDIR/fctl" PATH="$bin:/usr/bin:/bin" \
    "$ANFSD" run 2>>"$BATS_TEST_TMPDIR/anfsd.log" &
  ANFSD_PID=$!
  for i in $(seq 100); do
    [[ "$(nats stream subjects ANFS --json 2>/dev/null)" == *'"anfs.machine.anfs.container.removed": 1'* ]] && break
    sleep 0.1
  done
  run nats stream subjects ANFS --json
  [[ "$output" == *'"anfs.machine.anfs.podman.connected": 1'* ]] || { cat "$BATS_TEST_TMPDIR/anfsd.log"; false; }
  [[ "$output" == *'"anfs.machine.anfs.container.started": 1'* ]]
  [[ "$output" == *'"anfs.machine.anfs.container.created": 1'* ]]
  [[ "$output" == *'"anfs.machine.anfs.container.health": 2'* ]]
  [[ "$output" == *'"anfs.machine.anfs.container.died": 1'* ]]
  [[ "$output" != *exec* && "$output" != *sync* ]]
  run nats stream get ANFS --last-for anfs.machine.anfs.container.started --json
  local ev
  ev=$(yq -p json -oy -r '.data' <<< "$output" | base64 --decode)
  [ "$(yq -p json -oy -r '.subject' <<< "$ev")" = glitchtip_web_1 ]
  [ "$(yq -p json -oy -r '.actor' <<< "$ev")" = podman ]
  [ "$(yq -p json -oy -r '.data.pcm' <<< "$ev")" = glitchtip ]
  [ "$(yq -p json -oy -r '.data.id' <<< "$ev")" = 2f820df40bb2 ]
  grep -q '"state":"connected"' "$HOME/.local/state/anfs/tools/anfsd/podman.json"
}

# The notify sink through the kernel (anfs-hgiui), when ANFS_CORE_LIB names a kernel checkout's lib/anfs:
# the kernel's anfs on anfsd's PATH, its ANFS_NOTIFY_CMD (anfs.local.env) a file the notifications are
# appended to, never an OS notifier. the kernel's anfs bus test: through the shipper, the stream
# and the sink to anfs notification send, sent; a space's rule (notify: person) on report.created tells of
# one at its window's end, a type no rule names nothing; each sent one a line of anfs's log
@test "notify: anfs bus test and a space's notify: rule, through the kernel's anfs notification send" {
  [[ -n "${ANFS_CORE_LIB:-}" ]] || skip "ANFS_CORE_LIB names no kernel checkout's lib/anfs"
  local core="${ANFS_CORE_LIB%/distro/lib/anfs}" bin="$BATS_TEST_TMPDIR/bin" sp="$HOME/spaces/anfs" i
  local notes="$BATS_TEST_TMPDIR/notes"
  mkdir -p "$bin" "$sp" "$HOME/.local/lib/anfs.d" "$HOME/.local/bin" "$HOME/.config/anfs" "$HOME/.config/anfs/tools/anfsd"
  ln -s "$ANFS_CORE_LIB" "$HOME/.local/lib/anfs"
  ln -s "$core/packages/nats/home/.local/lib/anfs.d/nats" "$HOME/.local/lib/anfs.d/nats"
  ln -s "$core/packages/anfs/home/.config/anfs/anfs.env" "$HOME/.config/anfs/anfs.env"
  : > "$HOME/.config/anfs/user.list"; : > "$HOME/.config/anfs/system.list"
  printf 'ANFS_NOTIFY_CMD=printf "%%s|%%s\\n" "$ANFS_NOTIFY_TITLE" "$ANFS_NOTIFY_MESSAGE" >> %s\n' "$notes" > "$HOME/.config/anfs/anfs.local.env"
  ln -s "$core/distro/bin/anfs" "$bin/anfs"
  ln -s "$core/packages/anfsd/home/.local/bin/anfs-bus" "$bin/anfs-bus"
  ln -s "$(command -v bash)" "$bin/bash"; ln -s "$(command -v yq)" "$bin/yq"
  # wsm's projection: the space's row, its blocks (anfsd's, agm's) as sections, as wsm makes them
  spaces_put abcde23456 anfs-dev "$sp" '{"anfsd":{"routes":[{"on":"report.created","notify":"person"}]}}'
  printf 'id: abcde23456\nanfsd:\n  routes:\n    - {on: report.created, notify: person}\n' > "$sp/space.yml"
  ANFS_ANFSD_PODMAN=off PATH="$bin:/usr/bin:/bin" "$ANFSD" run 2>>"$BATS_TEST_TMPDIR/anfsd.log" &
  ANFSD_PID=$!
  for i in $(seq 100); do
    [[ "$(nats consumer info ANFS anfsd-notify --json 2>/dev/null)" == *anfs.abcde23456.anfs.report.created* ]] && break
    sleep 0.1
  done
  run env PATH="$bin:/usr/bin:/bin" ANFS_LOG=on "$bin/anfs-bus" test --wait 20
  [ "$status" -eq 0 ] || { echo "$output"; cat "$BATS_TEST_TMPDIR/anfsd.log"; false; }
  [[ "$output" == *"bus.tested"*"sent"*"ANFS_NOTIFY_CMD"* ]]
  grep -qx 'anfs: a test notification|anfs bus test: the bus reaches you here' "$notes"
  # the space's rule: report.created is told at the window's end (10 s), run.rejected is not
  now
  printf '{"specversion":"1.0","id":"%s-7000-8000-%012x","source":"/anfs/spaces/abcde23456","type":"io.anfs.report.created","subject":"r-20261220-1","time":"%s","datacontenttype":"application/json","actor":"shell:e2e","anfsv":1,"data":{"title":"pcm up hangs"}}\n' \
    "$P" 1 "$T" >> "$EV/abcde23456/$M.jsonl"
  printf '{"specversion":"1.0","id":"%s-7000-8000-%012x","source":"/anfs/spaces/abcde23456","type":"io.anfs.run.rejected","subject":"x","time":"%s","datacontenttype":"application/json","actor":"anfsd","anfsv":1,"data":{}}\n' \
    "$P" 2 "$T" >> "$EV/abcde23456/$M.jsonl"
  for i in $(seq 200); do
    grep -q 'r-20261220-1' "$notes" && break
    sleep 0.1
  done
  grep -qx 'anfs-dev: report.created r-20261220-1: pcm up hangs|anfs event ls' "$notes" || { cat "$notes"; cat "$BATS_TEST_TMPDIR/anfsd.log"; false; }
  [ "$(wc -l < "$notes")" -eq 2 ]
  grep -q 'notify: sent via ANFS_NOTIFY_CMD (from anfsd): anfs-dev: report.created r-20261220-1' "$HOME/.local/state/anfs/anfs.log"
  grep -q 'notify: sent via ANFS_NOTIFY_CMD: anfs-dev: report.created' "$BATS_TEST_TMPDIR/anfsd.log"
}
