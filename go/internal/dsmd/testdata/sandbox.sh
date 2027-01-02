#!/usr/bin/env bash
# dsmd's tests' sandbox (the quire-orm spike's bin/sandbox, in bash): homes of its own under DIR
# where the real dsm and wsm see only copies of stores, each a space of the organisation
# `sandbox`. HOME and every XDG and ANFS home are DIR's; the tools are this machine's (PATH, their
# packages through ANFS_PACKAGE_ROOT), read, never written; no nats state (nothing reaches a bus).
#
#   sandbox.sh build DIR SPACE=STORE_COPY...   make it (once): each copy cloned by wsm install
#   sandbox.sh env DIR                          its variables, NAME=VALUE lines (empty: unset)
#
# A STORE_COPY is a git clone of a store with no remote (never a real store).
set -euo pipefail

org=sandbox
cmd=${1:?build or env}
dir=${2:?the sandbox directory}
real_home=${DSMD_SANDBOX_REAL_HOME:-$HOME}

envlines() {
  local h
  printf '%s\n' "HOME=$dir/home" "ANFS_PACKAGE_ROOT=$real_home" \
    "PATH=$real_home/.local/bin:${PATH}" \
    "XDG_CONFIG_HOME=$dir/config" "XDG_DATA_HOME=$dir/data" "XDG_STATE_HOME=$dir/state" "XDG_CACHE_HOME=$dir/cache" \
    "ANFS_CONFIG_HOME=$dir/config/anfs" "ANFS_DATA_HOME=$dir/data/anfs" "ANFS_STATE_HOME=$dir/state/anfs" \
    "ANFS_CACHE_HOME=$dir/cache/anfs"
  for h in CONFIG DATA STATE CACHE; do
    printf 'MISE_%s_DIR=%s\n' "$h" "$(real_xdg "$h")/mise"
  done
  printf '%s\n' "_ANFS_MACHINE_DEFAULT=" "ANFS_LOG=off" "ANFS_EVENT_LOG=off" "ANFS_JOB=" "_ANFS_JOB_SAID=" \
    "ANFS_EVENT_SPOOL_DIR=" "ANFS_SPACE=" "ANFS_RPC=" "NATS_URL=nats://127.0.0.1:1" "TMPDIR=$dir/tmp" \
    "GIT_AUTHOR_NAME=sandbox" "GIT_AUTHOR_EMAIL=sandbox@example.invalid" \
    "GIT_COMMITTER_NAME=sandbox" "GIT_COMMITTER_EMAIL=sandbox@example.invalid" "GIT_CONFIG_NOSYSTEM=1" \
    "BUNDLE_GEMFILE=" "RUBYLIB="
}

real_xdg() {
  case $1 in
    CONFIG) printf '%s' "${XDG_CONFIG_HOME:-$real_home/.config}" ;;
    DATA) printf '%s' "${XDG_DATA_HOME:-$real_home/.local/share}" ;;
    STATE) printf '%s' "${XDG_STATE_HOME:-$real_home/.local/state}" ;;
    CACHE) printf '%s' "${XDG_CACHE_HOME:-$real_home/.cache}" ;;
  esac
}

case $cmd in
  env) envlines; exit 0 ;;
  build) shift 2 ;;
  *) echo "sandbox.sh: build or env" >&2; exit 64 ;;
esac

[[ -f "$dir/.built" ]] && exit 0
real_state=$(real_xdg STATE)
kernel=$(cd "$(dirname "$(readlink -f "$real_home/.local/bin/dsm")")/../../../../.." && pwd)
mkdir -p "$dir"/{home,config/anfs/organizations,data,state,cache,tmp}
while IFS='=' read -r k v; do
  if [[ -z "$v" ]]; then unset "$k"; else export "$k=$v"; fi
done < <(envlines)

# the organisation's default source: organization.yml and a space per store
src="$dir/data/anfs/sources/$org/anfs"
mkdir -p "$src/spaces"
printf 'name: %s\nsources:\n  anfs: {origin: .anfs}\n' "$org" > "$src/organization.yml"
printf 'id: %s0root0\n' "$org" > "$src/spaces/space.yml"
n=0 spaces=()
for a in "$@"; do
  space=${a%%=*} copy=${a#*=}
  n=$((n + 1))
  mkdir -p "$src/spaces/$space"
  printf 'id: %s0%04d\nrepositories:\n  - url: %s\n    name: docs\n    path: docs\ndsm:\n  stores:\n    docs: docs\n' \
    "$org" "$n" "$(cd "$copy" && pwd)" > "$src/spaces/$space/space.yml"
  spaces+=("$org/$space")
done
git -C "$src" init -q -b main
git -C "$src" add -A
git -C "$src" commit -q -m "the sandbox's spaces"
ln -sf "$src/organization.yml" "$dir/config/anfs/organizations/$org.yml"
# the schemas' catalog dsm reads every record through: the kernel as organisation anfs's source
# kernel, as anfs source update links it (read only)
mkdir -p "$dir/data/anfs/sources/anfs"
ln -sfn "$kernel" "$dir/data/anfs/sources/anfs/kernel"
printf 'organizations:\n  %s: {resolve: auto}\n  anfs: {resolve: auto, sources: {kernel: {origin: "%s"}}}\n' "$org" "$kernel" > "$dir/config/anfs/machine.yml"

# what ppm says is installed: copies of the trackers of the tools the tests run
mkdir -p "$ANFS_STATE_HOME/tools/ppm/installed/anfs"
for t in core dsm wsm; do
  [[ -f "$real_state/anfs/tools/ppm/installed/anfs/$t.yml" ]] &&
    cp "$real_state/anfs/tools/ppm/installed/anfs/$t.yml" "$ANFS_STATE_HOME/tools/ppm/installed/anfs/"
done

# the kinds register's cache, as core's tests seed it (core/tests/kinds.bash)
mkdir -p "$ANFS_STATE_HOME/kinds"
K=$kernel PKGS="core dsm" bash -c '
  source "$K/distro/lib/anfs/kinds.sh"
  for p in $PKGS; do printf "#watch %s\n" "$K/packages/$p/package.yml"; done
  for p in $PKGS; do
    P="$p" yq -r "(.meta.kinds // []) as \$v | strenv(P) as \$p | $_ANFS_KINDS_EXPR" "$K/packages/$p/package.yml" |
      sed -E "s| -- | package=anfs/$p -- |; / package=/!s|\$| package=anfs/$p|"
  done' > "$ANFS_STATE_HOME/kinds/declared"

# the tools' declared views (dsm view list: core's declared cache, lib/anfs/declared.sh), as
# ppm's installs declare them and dsm's tests/views.bats seeds them: those packages' meta.dsm.view
mkdir -p "$ANFS_STATE_HOME/declared"
for p in core dsm; do
  v=$(yq -o json -I0 '.meta.dsm.view // ""' "$kernel/packages/$p/package.yml")
  [[ -z "$v" || "$v" == '""' ]] || printf 'anfs/%s\t%s\t%s\n' "$p" "$kernel/packages/$p" "$v"
done > "$ANFS_STATE_HOME/declared/dsm.view"

# the toolkit API's declared tools (anfs rpc's cache): dsm
mkdir -p "$ANFS_STATE_HOME/rpc"
printf 'dsm\tanfs/dsm\n' > "$ANFS_STATE_HOME/rpc/declared"

(cd "$dir" && wsm install -y "$org" "${spaces[@]}" </dev/null >"$dir/install.log" 2>&1) ||
  { tail -5 "$dir/install.log" >&2; exit 1; }
date -u +%FT%TZ > "$dir/.built"
