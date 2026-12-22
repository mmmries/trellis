#!/usr/bin/env bash
# The release upgrade battery (docs/releasing.md, "The upgrade battery"): a
# released CLI (--old-tag) defines and builds databases of every definition
# shape, the release candidate takes them over, and each check prints PASS,
# FAIL, INFO, MANUAL or SKIP. Exit 0 when nothing FAILed, 1 otherwise, 2 for a usage or
# setup error. A step it prints MANUAL for is not run; the runbook has its
# commands.
#
#   upgrade-battery.sh [options] [step ...]
#
# Steps (default: all, in this order):
#   migrations    1. the tag's files and history rows unchanged; refuses a tampered checksum (control)
#   definitions   2. every shape resumes, converges, self_check is clean
#   grammar       3. definitions the candidate refuses or keys differently pause with a remedy, and it works
#                    (from a release before 0.2.0; from 0.2.0 on only the define-time-check cases run)
#   inflight      4. mid-build, mid-rebuild, paused, held key, waiting for capture
#   structure     5a. a structure.sql dumped by the old release loads and builds
#   pgrestore     5b. a pg_dump/pg_restore of an old-release database (documented pauses, then RESUME)
#   basebackup    5c. a pg_basebackup restore of a running old-release database
#   clients       6. Ruby gem and Elixir package (manual)
#   mixed         7. the candidate takes over from a live old release: it raises the floor, the
#                    old one stands by, its drains in flight end, then the candidate claims
#                    (`trellis run`, an embedded worker, and `migrate` + define with a paged
#                    drain in flight), audited: no old write commits after the claim
#   ring          7b. the candidate takes over a full ring the old release wrote, with a backlog,
#                    a dump holding every table and a batch that won't drain: no row lost or applied twice
#   downgrade     8. the old release on a database the candidate wrote (ADR-0024)
#   rollback      9. `rollback --to` the old release, its rebuild, the hold, then forward again
#
# Options:
#   --candidate REV|DIR   the release candidate: a directory or a git revision.
#                         Default: the checkout this script is in.
#   --candidate-version V the version string the candidate is built as (default:
#                         the release the candidate develops, DEVELOPING in
#                         trellis/src/defs/floor.rs. A candidate must report
#                         the release version exactly, since version handover
#                         compares the exact string). It is set in a scratch
#                         checkout, never in the tree under test, and nothing
#                         is committed. `none` builds the tree with the version
#                         it carries.
#   --candidate-bin PATH  use this CLI binary; the candidate's source is still
#                         needed (--candidate) for the library probe, which is
#                         built reporting the binary's version
#   --old-tag TAG         the released version to start from (default v0.1.0; v0.2.x
#                         starting points skip the cases that are 0.1-only)
#   --old-bin PATH        use this CLI binary instead of the tag's release asset
#   --old-src DIR         the old build's source tree, for the library probe and
#                         --build-old, instead of a checkout of the tag (with
#                         --old-bin, to try a pair before the old one is tagged)
#   --build-old           build the tag's CLI instead of downloading the asset
#                         (also the fallback when the download fails)
#   --pg-bin DIR          PostgreSQL 15+ bin directory (default PGBIN, then
#                         ~/.asdf/installs/postgres/17.11/bin, then PATH)
#   --port N              cluster port (default 31920, below Linux's ephemeral range; the basebackup clone uses N+1)
#   --work DIR            scratch directory (default <repo>/target/upgrade-battery)
#   --keep                keep clusters running and files in place on exit
#   -h, --help            this text
#
# A revision is built in a scratch worktree. A directory is built in place only
# with --candidate-version none; otherwise it is rebuilt in a scratch worktree
# of its HEAD with the directory's uncommitted and untracked changes copied in.
# --candidate-bin is used as it is: its own version is the candidate's.
#
# Needs: git, cargo, curl or gh (to download the release), PostgreSQL 15+
# server binaries (initdb, pg_ctl, psql, pg_dump, pg_restore, pg_basebackup).
# Starts throwaway clusters of its own on 127.0.0.1, trust auth, and touches no
# other database. The probe crate (upgrade-battery/check) is built against the
# tag and against the candidate for the two library calls the CLI lacks.
# Uses SF_GH_TOKEN (or GH_TOKEN) for `gh` when set.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
upstream=salesforce-misc/trellis

old_tag=v0.1.0
old_bin=""
old_src_dir=""
build_old=0
candidate="$repo"
candidate_bin=""
cand_ver_req="" # empty: the release the candidate develops
pg_bin="${PGBIN:-}"
port=31920
work="$repo/target/upgrade-battery"
keep=0
steps=()

usage() { sed -n '2,/^set -e/p' "$0" | sed '$d; s/^# \{0,1\}//'; }
die() { echo "upgrade-battery: $*" >&2; exit 2; }

while [ $# -gt 0 ]; do
  case "$1" in
    --candidate) candidate="${2:?--candidate needs a revision or directory}"; shift 2 ;;
    --candidate-bin) candidate_bin="${2:?}"; shift 2 ;;
    --candidate-version) cand_ver_req="${2:?--candidate-version needs a version or none}"; shift 2 ;;
    --old-tag) old_tag="${2:?}"; shift 2 ;;
    --old-bin) old_bin="${2:?}"; shift 2 ;;
    --old-src) old_src_dir=$(cd "${2:?}" && pwd) || die "no directory $2"; shift 2 ;;
    --build-old) build_old=1; shift ;;
    --pg-bin) pg_bin="${2:?}"; shift 2 ;;
    --port) port="${2:?}"; shift 2 ;;
    --work) work="${2:?}"; shift 2 ;;
    --keep) keep=1; shift ;;
    -h|--help) usage; exit 0 ;;
    -*) die "unknown option $1 (--help lists them)" ;;
    *) steps+=("$1"); shift ;;
  esac
done
[ -z "$cand_ver_req" ] || [ "$cand_ver_req" = none ] || [[ "$cand_ver_req" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] ||
  die "--candidate-version $cand_ver_req is not a version (want e.g. 0.3.0, or none)"
all_steps="migrations definitions grammar inflight structure pgrestore basebackup clients mixed ring downgrade rollback"
[ ${#steps[@]} -gt 0 ] || read -r -a steps <<< "$all_steps"
for s in "${steps[@]}"; do
  case " $all_steps " in *" $s "*) ;; *) die "unknown step $s (steps: $all_steps)" ;; esac
done
want() { local s; for s in "${steps[@]}"; do [ "$s" = "$1" ] && return 0; done; return 1; }

if [ -z "$pg_bin" ]; then
  if [ -x "$HOME/.asdf/installs/postgres/17.11/bin/initdb" ]; then pg_bin="$HOME/.asdf/installs/postgres/17.11/bin"
  elif command -v initdb >/dev/null 2>&1; then pg_bin=$(dirname "$(command -v initdb)")
  else die "no PostgreSQL server binaries: pass --pg-bin"; fi
fi
for b in initdb pg_ctl psql pg_dump pg_restore pg_basebackup; do
  [ -x "$pg_bin/$b" ] || die "$pg_bin/$b not found"
done
for b in git cargo; do command -v "$b" >/dev/null 2>&1 || die "$b not found"; done

mkdir -p "$work/logs"
work=$(cd "$work" && pwd)
logs="$work/logs"
port_b=$((port + 1))

# ---------------------------------------------------------------- reporting
results=()
fails=0
record() { # PASS|FAIL|INFO|MANUAL|SKIP <step> <message>
  printf '%-6s %-12s %s\n' "$1" "$2" "$3"
  results+=("$1|$2|$3")
  [ "$1" != FAIL ] || fails=$((fails + 1))
}
say() { printf '== %s\n' "$*"; }

# ---------------------------------------------------------------- processes
bg_pids=()
clusters=()
extra_worktrees=()
cleanup() {
  local p
  for p in ${bg_pids[@]+"${bg_pids[@]}"}; do kill -KILL "$p" 2>/dev/null || true; done
  if [ "$keep" -eq 0 ]; then
    for p in ${clusters[@]+"${clusters[@]}"}; do "$pg_bin/pg_ctl" -D "$p" -m immediate stop >/dev/null 2>&1 || true; done
    for p in ${extra_worktrees[@]+"${extra_worktrees[@]}"}; do git -C "$repo" worktree remove --force "$p" >/dev/null 2>&1 || true; done
  fi
}
trap cleanup EXIT

url() { echo "postgres://postgres@127.0.0.1:$1/$2"; } # port db
sql() { # port db psql-args...
  local p=$1 d=$2; shift 2
  "$pg_bin/psql" -X -q -h 127.0.0.1 -p "$p" -U postgres -d "$d" -v ON_ERROR_STOP=1 "$@"
}
scalar() { sql "$1" "$2" -At -c "$3"; } # port db query
trellis() { # port db bin args...  (the CLI against a database)
  local p=$1 d=$2 b=$3; shift 3
  TRELLIS_DATABASE_URL=$(url "$p" "$d") "$b" "$@"
}

start_cluster() { # dir port
  local dir=$1 p=$2
  mkdir -p "$dir/sock"
  "$pg_bin/pg_ctl" -D "$dir/data" -o "-p $p -k $dir/sock -c listen_addresses=127.0.0.1 -c fsync=off -c max_connections=300 -c track_commit_timestamp=on" \
    -l "$logs/pg-$p.log" -w start >/dev/null
  clusters+=("$dir/data")
}

# run_bg <name> <port> <db> <bin> [run args]: `trellis run` in the background.
run_bg() {
  local name=$1 p=$2 d=$3 b=$4; shift 4
  TRELLIS_DATABASE_URL=$(url "$p" "$d") "$b" run "$@" >"$logs/run-$name.log" 2>&1 &
  echo $! >"$work/run-$name.pid"
  bg_pids+=("$!")
}
stop_run() { # name: graceful (Ctrl-C), as an operator stops it
  local pid i
  pid=$(cat "$work/run-$1.pid" 2>/dev/null) || return 0
  kill -INT "$pid" 2>/dev/null || return 0
  for i in $(seq 1 60); do kill -0 "$pid" 2>/dev/null || return 0; sleep 0.5; done
  kill -KILL "$pid" 2>/dev/null || true
}
run_alive() { local pid; pid=$(cat "$work/run-$1.pid" 2>/dev/null) && kill -0 "$pid" 2>/dev/null; }
# worker_bg <name> <port> <db> <probe> <target>: an embedded application's
# worker in the background (the probe's `worker`: staging and drain threads,
# never `migrate`), printing <target>'s status as it changes. Stopped and
# checked like a `trellis run` (stop_run, run_alive).
worker_bg() {
  local name=$1 p=$2 d=$3 b=$4 t=$5
  TRELLIS_DATABASE_URL=$(url "$p" "$d") "$b" worker "$t" >"$logs/run-$name.log" 2>&1 &
  echo $! >"$work/run-$name.pid"
  bg_pids+=("$!")
}

# status_lines <port> <db> <bin>: "name=status" per definition, from the CLI.
status_lines() {
  trellis "$1" "$2" "$3" status 2>/dev/null | sed -n 's/^  target=[^.]*\.\([^ ]*\) status=\([^ ]*\).*/\1=\2/p'
}
status_of() { status_lines "$1" "$2" "$3" | sed -n "s/^$4=//p"; } # port db bin name
# stored_status <port> <db> <name>: the catalog's word (no CLI, so no `catching_up`).
stored_status() { scalar "$1" "$2" "select status from trellis.transform_definitions where target_table = 'public.$3'"; }

# wait_for <seconds> <description> <command...>: poll until the command succeeds.
wait_for() {
  local limit=$1 what=$2 i; shift 2
  for i in $(seq 1 $((limit * 2))); do "$@" && return 0; sleep 0.5; done
  echo "upgrade-battery: timed out after ${limit}s waiting for $what" >&2
  return 1
}
all_status() { # port db bin status name...
  local p=$1 d=$2 b=$3 want=$4 n got; shift 4
  got=$(status_lines "$p" "$d" "$b")
  for n in "$@"; do grep -qx "$n=$want" <<<"$got" || return 1; done
}
wait_all() { wait_for "${WAIT:-180}" "$5... $4" all_status "$@"; } # port db bin status name...

failure_reason() { # port db name -> capture_failures.error
  scalar "$1" "$2" "select cf.error from trellis.capture_failures cf join trellis.transform_definitions d on d.id = cf.transform_id where d.target_table = 'public.$3'"
}
paused_with() { # port db name pattern: stored paused, and capture_failures.error matches
  [ "$(stored_status "$1" "$2" "$3")" = paused ] && failure_reason "$1" "$2" "$3" | grep -qE "$4"
}
history() { scalar "$1" "$2" "select version, name, checksum, applied_on from trellis.refinery_schema_history order by version"; }

# ver_cmp <a> <b>: -1, 0 or 1, comparing two major.minor.patch releases.
ver_cmp() {
  awk -v a="$1" -v b="$2" 'BEGIN {
    split(a, x, "."); split(b, y, ".")
    for (i = 1; i <= 3; i++) {
      if (x[i] + 0 < y[i] + 0) { print -1; exit }
      if (x[i] + 0 > y[i] + 0) { print 1; exit }
    }
    print 0 }'
}
# release_of <version>: its major.minor.patch (`trellis 0.3.0-rc.1` is 0.3.0).
release_of() { local v=${1#trellis }; echo "${v%%[-+]*}"; }
# ---------------------------------------------------------------- takeover audit
# The old release runs as role trellis_old in the mixed step (run_old_bg), so
# every write it commits is told from the candidate's by session_user, even in
# a build chunk's transaction, which sets its own application_name.
run_old_bg() { # name port db: the old release's `trellis run`, as trellis_old
  TRELLIS_DATABASE_URL="postgres://trellis_old@127.0.0.1:$2/$3?application_name=trellis-old" "$old_bin" run >"$logs/run-$1.log" 2>&1 &
  echo $! >"$work/run-$1.pid"
  bg_pids+=("$!")
}
# audit_install <port> <db>: statement triggers on every Trellis table and every
# target recording (session_user, application_name, xid, table), and a row
# trigger recording the transaction that changes the owner (the claim). With
# track_commit_timestamp, audit_after_claim compares commits with the claim's.
# audit.slow(seconds) is a trigger a case puts on a target to hold each old
# transaction writing there once, so a paged drain stays in flight across the
# yield.
audit_install() {
  sql "$1" "$2" <<'EOF'
create schema audit;
create table audit.w(usr text not null, app text, xid bigint not null, tbl text not null);
create table audit.claim(version text, xid bigint not null);
create function audit.stmt() returns trigger language plpgsql as $f$
begin
  insert into audit.w values (session_user, current_setting('application_name'), txid_current(), tg_table_schema || '.' || tg_table_name);
  return null;
end $f$;
create function audit.inst() returns trigger language plpgsql as $f$
begin insert into audit.claim values (new.attached_version, txid_current()); return null; end $f$;
create function audit.slow() returns trigger language plpgsql as $f$
begin
  -- Once per transaction: a drain page writes its target in many statements.
  if session_user = 'trellis_old' and current_setting('battery.slept', true) is distinct from txid_current()::text then
    perform set_config('battery.slept', txid_current()::text, true);
    perform pg_sleep(tg_argv[0]::float8);
  end if;
  return null;
end $f$;
do $d$ declare r record; begin
  for r in select c.oid::regclass t from pg_class c
            where c.relkind in ('r', 'p')
              and (c.relnamespace = 'trellis'::regnamespace
                   or c.oid in (select to_regclass(target_table) from trellis.transform_definitions)) loop
    execute format('create trigger zz_battery_audit after insert or update or delete or truncate on %s for each statement execute function audit.stmt()', r.t);
  end loop;
end $d$;
create trigger zz_battery_claim after update on trellis.trellis_instance for each row
  when (new.attached_version is distinct from old.attached_version) execute function audit.inst();
EOF
}
# audit_after_claim <port> <db> [target]: "claimed drain chunk before across",
# counting the old release's committed transactions (not its worker_registry
# heartbeat, which a standby keeps writing, ADR-0023 rule 2): those after the claim
# (drain and the rest; build chunks apart), those before it, and those on
# [target] committed after the floor was raised and before the claim.
audit_after_claim() {
  local cts='pg_xact_commit_timestamp((xid % 4294967296)::text::xid)'
  scalar "$1" "$2" "with c as (select min($cts) ts from audit.claim where version = '$cand_ver'),
      f as (select min($cts) ts from audit.w where tbl = 'trellis.catalog_floor' and usr <> 'trellis_old'),
      o as (select *, $cts cts from audit.w where usr = 'trellis_old' and tbl <> 'trellis.worker_registry' and $cts is not null)
    select (select ts is not null from c),
      count(distinct xid) filter (where cts > (select ts from c) and app is distinct from 'trellis build chunk'),
      count(distinct xid) filter (where cts > (select ts from c) and app = 'trellis build chunk'),
      count(distinct xid) filter (where cts <= (select ts from c)),
      count(distinct xid) filter (where tbl = 'public.${3:-none}' and cts > (select ts from f) and cts <= (select ts from c))
    from o" | tr '|' ' '
}
# old_gone <port> <db>: no session of the old role on <db>.
old_gone() { [ "$(scalar "$1" "$2" "select count(*) from pg_stat_activity where usename = 'trellis_old' and datname = '$2'")" = 0 ]; }
# audit_record <port> <db> <label> <old run name>: the audit's verdict. The old
# instance is killed first (a graceful stop's own writes aren't the question)
# and its sessions waited out, so a write it still had in flight is either
# committed and counted, or never commits. An old drain write after the claim
# fails; an old build chunk after it is the documented transition gap
# (docs/known-correctness-gaps.md), so INFO.
audit_record() {
  local claimed drain chunk before pid
  if pid=$(cat "$work/run-$4.pid" 2>/dev/null); then kill -KILL "$pid" 2>/dev/null || true; fi
  wait_for 30 "$old_tag's sessions to end" old_gone "$1" "$2" ||
    record FAIL mixed "$3: $old_tag's sessions outlived its process, so the audit can't be final"
  read -r claimed drain chunk before _ <<<"$(audit_after_claim "$1" "$2")"
  if [ "$claimed" != t ]; then
    record FAIL mixed "$3: the audit saw no claim by $cand_ver"
  elif [ "${before:-0}" -eq 0 ]; then
    record FAIL mixed "$3: the audit saw no $old_tag write at all, so it shows nothing"
  elif [ "$drain" -eq 0 ]; then
    record PASS mixed "$3: no $old_tag write committed after the claim ($before of its transactions before it)"
  else
    record FAIL mixed "$3: $drain $old_tag transactions committed after the claim, on $(scalar "$1" "$2" "select string_agg(distinct tbl, ',') from audit.w where usr = 'trellis_old' and tbl <> 'trellis.worker_registry' and pg_xact_commit_timestamp((xid % 4294967296)::text::xid) > (select min(pg_xact_commit_timestamp((xid % 4294967296)::text::xid)) from audit.claim where version = '$cand_ver')")"
  fi
  [ "${chunk:-0}" -eq 0 ] || record INFO mixed "$3: $chunk $old_tag build chunks committed after the claim (the documented transition gap; self_check detects it)"
}
owner_is() { [ "$(scalar "$1" "$2" "select coalesce(attached_version, '') from trellis.trellis_instance" 2>/dev/null)" = "$3" ]; } # port db version
catalog_floor() { scalar "$1" "$2" "select version from trellis.catalog_floor" 2>/dev/null; } # port db
floor_raised() { local f; f=$(catalog_floor "$1" "$2") && [ -n "$f" ] && [ "$(ver_cmp "$f" "$old_rel")" -gt 0 ]; } # port db
# migrate_new <port> <db>: the candidate's `migrate`, run again while it fails
# with the takeover's timeout (T0256), as docs/upgrading.md says; prints the
# number of runs. Fails on any other error or after 5 runs.
migrate_new() {
  local i out
  for i in 1 2 3 4 5; do
    if out=$(trellis "$1" "$2" "$candidate_bin" migrate 2>&1); then echo "$out" >>"$logs/migrate-$2.log"; echo "$i"; return 0; fi
    echo "$out" >>"$logs/migrate-$2.log"
    grep -q T0256 <<<"$out" || { echo "$i"; return 1; }
  done
  echo "$i"; return 1
}

# ---------------------------------------------------------------- writers
writer_sql="$work/writer.sql"
cat >"$writer_sql" <<'EOF'
insert into orders select 100000 + (random()*900000)::int, 1+(random()*49)::int, (random()*1000)::numeric(12,2), 'w' from generate_series(1,20) on conflict do nothing;
update orders set amount = amount + 1 where id in (select 1+(random()*2000)::int from generate_series(1,20));
update orders set customer_id = 1+(random()*49)::int where id in (select 1+(random()*2000)::int from generate_series(1,10));
delete from orders where id in (select 100000+(random()*900000)::int from generate_series(1,10));
update customers set region = case when random() < 0.5 then 'r1' else 'r2' end where id = 1+(random()*49)::int;
update ledger set n = (random()*6)::int where id <> 5 and id in (select 1+(random()*99)::int from generate_series(1,5));
insert into events select (random()*1000000)::bigint, (random()*20)::bigint, 1 from generate_series(1,10) on conflict do nothing;
update events set v = v + 1 where tenant = (random()*20)::bigint;
delete from events where (id, tenant) in (select id, tenant from events limit 5);
EOF
writer_iters=0       # iterations of the writers stopped last
writer_iters_total=0 # iterations of every writers run (the downgrade step starts its own)
start_writers() { # port db
  : >"$work/writers.on"; : >"$work/writer-iters.log"
  (
    while [ -e "$work/writers.on" ]; do
      sql "$1" "$2" -f "$writer_sql" >>"$logs/writers.log" 2>&1 || true
      echo >>"$work/writer-iters.log"
      sleep 0.05
    done
  ) &
  bg_pids+=("$!")
}
stop_writers() {
  rm -f "$work/writers.on"
  sleep 1
  writer_iters=$(wc -l <"$work/writer-iters.log" 2>/dev/null || echo 0)
  writer_iters_total=$((writer_iters_total + writer_iters))
}

held_key() { [ "$(scalar "$1" "$2" "select count(*) from trellis.poison")" -ge 1 ]; } # port db
# A key held on one target: the wait for a specific held key must not be satisfied by another's.
held_key_of() { [ "$(scalar "$1" "$2" "select count(*) from trellis.poison p join trellis.transform_definitions d on d.id = p.transform_id where d.target_table = 'public.$3'")" -ge 1 ]; } # port db target
builds_in_flight() { [ "$(scalar "$1" "$2" "select count(*) from trellis.transform_definitions where status = 'backfilling'")" -ge "$3" ]; }
paused_columns() { scalar "$1" "$2" "select count(*) from trellis.column_status where transform_table ~ '(^|[.])orders_wide$' and column_name = 'plus3'"; }

ring_rows() { # port db: rows in the ring's segment tables (no XML: not every server is built with libxml)
  local t q=""
  for t in $(scalar "$1" "$2" "select relname from pg_class where relnamespace = 'trellis'::regnamespace and relkind = 'r' and relname ~ '^seg_[0-9]+\$'"); do
    q="$q + (select count(*) from trellis.$t)"
  done
  scalar "$1" "$2" "select 0$q"
}

# ---------------------------------------------------------------- the old build
say "obtaining $old_tag"
if [ -z "$old_bin" ]; then
  case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) triple=x86_64-unknown-linux-gnu ;;
    Linux-aarch64|Linux-arm64) triple=aarch64-unknown-linux-gnu ;;
    Darwin-arm64) triple=aarch64-apple-darwin ;;
    Darwin-x86_64) triple=x86_64-apple-darwin ;;
    *) triple="" ;;
  esac
  asset="trellis-$old_tag-$triple.tar.gz"
  dl="$work/dl-$old_tag"
  if [ "$build_old" -eq 0 ] && [ -n "$triple" ]; then
    mkdir -p "$dl"
    ok=0
    if command -v gh >/dev/null 2>&1 &&
      GH_TOKEN="${SF_GH_TOKEN:-${GH_TOKEN:-}}" gh release download "$old_tag" --repo "$upstream" \
        -p "$asset" -p SHA256SUMS --dir "$dl" --clobber >/dev/null 2>&1; then ok=1
    elif curl -fsSL -o "$dl/$asset" "https://github.com/$upstream/releases/download/$old_tag/$asset" &&
      curl -fsSL -o "$dl/SHA256SUMS" "https://github.com/$upstream/releases/download/$old_tag/SHA256SUMS"; then ok=1; fi
    if [ "$ok" -eq 1 ]; then
      want_sum=$(awk -v a="$asset" '$2 == a { print $1 }' "$dl/SHA256SUMS")
      got_sum=$( (sha256sum "$dl/$asset" 2>/dev/null || shasum -a 256 "$dl/$asset") | awk '{ print $1 }')
      [ -n "$want_sum" ] && [ "$want_sum" = "$got_sum" ] || die "$asset does not match SHA256SUMS"
      tar -xzf "$dl/$asset" -C "$dl"
      old_bin=$(find "$dl" -name trellis -type f -perm -u+x | head -1)
      [ -n "$old_bin" ] || die "no trellis binary in $asset"
      echo "published $asset, checksum verified"
    else
      echo "download of $asset failed; building the tag instead" >&2
      build_old=1
    fi
  else
    build_old=1
  fi
fi
# checkout_at <dir> <rev>: a scratch worktree at that revision. One a kept or
# killed run left behind is moved to <rev>, so a re-run never tests a stale tree.
checkout_at() {
  if [ -f "$1/.git" ]; then
    git -C "$1" checkout -q --force --detach "$2" && git -C "$1" clean -fdq
  else
    rm -rf "$1"; git -C "$repo" worktree prune
    git -C "$repo" worktree add -q --detach "$1" "$2"
  fi
}
old_src=$old_src_dir
ensure_old_src() {
  [ -n "$old_src" ] && return 0
  git -C "$repo" rev-parse --verify -q "$old_tag^{commit}" >/dev/null ||
    git -C "$repo" fetch -q upstream "refs/tags/$old_tag:refs/tags/$old_tag" ||
    { echo "tag $old_tag is not in this repository and could not be fetched" >&2; return 1; }
  checkout_at "$work/old-src" "$old_tag" || return 1
  old_src="$work/old-src"
  extra_worktrees+=("$old_src")
}
if [ "$build_old" -eq 1 ] && [ -z "$old_bin" ]; then
  ensure_old_src || die "cannot build $old_tag"
  (cd "$old_src" && CARGO_TARGET_DIR="$work/old-target" cargo build --release -p trellis-cli --locked) >"$logs/build-old.log" 2>&1 ||
    die "building $old_tag failed (see $logs/build-old.log)"
  old_bin="$work/old-target/release/trellis"
fi
old_version=$("$old_bin" --version)
echo "old: $old_bin ($old_version)"
old_rel=$(release_of "$old_version")
# 0.2.0 and later accept the grammar, keys and literals the candidate does: the
# cases that exist because a release before 0.2.0 read them differently are not
# upgrade cases from it (old_pre020=0 skips them).
old_pre020=1
case "${old_version#trellis }" in 0.0.*|0.1.*) ;; *) old_pre020=0 ;; esac

# ---------------------------------------------------------------- the candidate
say "building the candidate"
# developing_release: the release the candidate's tree develops (`DEVELOPING`
# in trellis/src/defs/floor.rs), which a candidate reports as its version.
developing_release() {
  local rs=trellis/src/defs/floor.rs text
  if [ -d "$candidate" ]; then text=$(cat "$candidate/$rs") || return 1
  else text=$(git -C "$repo" show "$candidate:$rs") || return 1; fi
  sed -n 's/^pub const DEVELOPING: Release = Release::new(\([0-9]*\), \([0-9]*\), \([0-9]*\));$/\1.\2.\3/p' <<<"$text" | grep .
}
# The version handover compares the exact version string, so a candidate is
# built reporting the release version, set in a scratch checkout: the tree under
# test is never touched and nothing is committed.
override_version=""
cand_prebuilt=0
if [ -n "$candidate_bin" ]; then
  cand_prebuilt=1
  # The probe opens the database beside the binary, so it reports its version.
  override_version=$("$candidate_bin" --version) || die "$candidate_bin --version failed"
  override_version=${override_version#trellis }
elif [ -z "$cand_ver_req" ]; then
  override_version=$(developing_release) || die "cannot read DEVELOPING of the candidate: pass --candidate-version"
elif [ "$cand_ver_req" != none ]; then override_version=$cand_ver_req; fi
cand_dirty=""
if [ -d "$candidate" ] && [ -z "$override_version" ]; then
  cand_src=$(cd "$candidate" && pwd)
  cand_target="$cand_src/target"
elif [ -d "$candidate" ]; then
  # The checkout's top level, so a subdirectory candidate copies every change.
  dir_src=$(git -C "$candidate" rev-parse --show-toplevel) || die "$candidate is not a git checkout"
  cand_src="$work/cand-src"
  cand_head=$(git -C "$dir_src" rev-parse HEAD) || die "$dir_src is not a git checkout"
  checkout_at "$cand_src" "$cand_head" || die "cannot check out $cand_head of $dir_src (the candidate directory must be a worktree of $repo)"
  extra_worktrees+=("$cand_src")
  # A plain patch for git apply, whatever the user's diff settings.
  git -C "$dir_src" diff --binary --no-color --no-ext-diff --no-textconv --no-relative \
    --src-prefix=a/ --dst-prefix=b/ HEAD >"$work/cand-uncommitted.patch"
  [ ! -s "$work/cand-uncommitted.patch" ] || git -C "$cand_src" apply --whitespace=nowarn "$work/cand-uncommitted.patch" ||
    die "cannot copy the uncommitted changes of $dir_src"
  git -C "$dir_src" ls-files -z --others --exclude-standard >"$work/cand-untracked.list"
  if [ -s "$work/cand-untracked.list" ]; then
    (cd "$dir_src" && tar -cf - --null -T "$work/cand-untracked.list") | tar -xf - -C "$cand_src" ||
      die "cannot copy the untracked files of $dir_src"
  fi
  [ -z "$(git -C "$dir_src" status --porcelain 2>/dev/null)" ] || cand_dirty="+uncommitted changes"
  cand_target="$work/cand-target"
else
  cand_src="$work/cand-src"
  checkout_at "$cand_src" "$candidate" || die "cannot check out the candidate $candidate"
  extra_worktrees+=("$cand_src")
  cand_target="$work/cand-target"
fi
cand_rev=$(git -C "${dir_src:-$cand_src}" rev-parse --short HEAD 2>/dev/null || echo unknown)
[ -n "${dir_src:-}" ] || [ -z "$(git -C "$cand_src" status --porcelain 2>/dev/null)" ] || cand_dirty="+uncommitted changes"
if [ -n "$override_version" ]; then
  # The crates the CLI and the library read their version from, and the
  # lockfile entries for them (the build is --locked).
  for f in cli/Cargo.toml trellis/Cargo.toml; do
    V="$override_version" perl -0pi -e 's/^version = "[^"]*"$/version = "$ENV{V}"/m' "$cand_src/$f"
  done
  (cd "$cand_src" && cargo update --workspace --offline --quiet) >"$logs/set-version.log" 2>&1 ||
    die "setting the candidate's version in the scratch checkout failed (see $logs/set-version.log)"
  for c in trellis-cli trellis; do
    got=$(cd "$cand_src" && cargo pkgid -p "$c" --offline | sed 's/.*[#@]//')
    [ "$got" = "$override_version" ] || die "the scratch checkout's $c is version $got, not $override_version"
  done
fi
if [ -z "$candidate_bin" ]; then
  (cd "$cand_src" && CARGO_TARGET_DIR="$cand_target" cargo build --release -p trellis-cli --locked) >"$logs/build-candidate.log" 2>&1 ||
    die "building the candidate failed (see $logs/build-candidate.log)"
  candidate_bin="$cand_target/release/trellis"
fi
cand_version=$("$candidate_bin" --version)
cand_ver=${cand_version#trellis }
[ -z "$override_version" ] || [ "$cand_ver" = "$override_version" ] ||
  die "the candidate binary reports version '$cand_ver', not $override_version"
if [ "$cand_prebuilt" -eq 1 ]; then cand_built="a prebuilt binary: version $cand_ver as it is (--candidate-version applies to builds; the probe is built as $cand_ver)"
elif [ -n "$override_version" ]; then cand_built="built as version $override_version, set in a scratch checkout, never committed"
else cand_built="built with the version the tree carries"; fi
echo "candidate: $candidate_bin ($cand_version) at $cand_rev$cand_dirty, $cand_built"

# build_probe <name> <source tree>: the library probe against that tree.
build_probe() {
  local name=$1 src=$2 d="$work/probe-$1"
  rm -rf "$d"; mkdir -p "$d"
  cp -r "$repo/.github/scripts/upgrade-battery/check/." "$d/"
  sed -i.bak "s#TRELLIS_PATH#$src/trellis#" "$d/Cargo.toml" && rm -f "$d/Cargo.toml.bak"
  cp "$src/Cargo.lock" "$d/Cargo.lock"
  if (cd "$d" && CARGO_TARGET_DIR="$d/target" cargo build --release) >"$logs/build-probe-$name.log" 2>&1; then
    echo "$d/target/release/upgrade-battery-check"
  else
    return 1
  fi
}
probe_old=""
probe_new=""
if probe_new=$(build_probe candidate "$cand_src"); then :; else
  probe_new=""; echo "the probe does not build against the candidate (see $logs/build-probe-candidate.log)" >&2
fi
if ensure_old_src 2>/dev/null && probe_old=$(build_probe old "$old_src"); then :; else
  probe_old=""; echo "the probe does not build against $old_tag (see $logs/build-probe-old.log)" >&2
fi
probe() { # <probe-bin> port db args...
  local b=$1 p=$2 d=$3; shift 3
  TRELLIS_DATABASE_URL=$(url "$p" "$d") "$b" "$@"
}

# ---------------------------------------------------------------- the cluster
say "starting a cluster on port $port"
# A cluster a kept or killed run left running is stopped before its directory goes.
for d in "$work/cluster-a/data" "$work/cluster-b/data"; do
  [ ! -f "$d/postmaster.pid" ] || "$pg_bin/pg_ctl" -D "$d" -m immediate stop >/dev/null 2>&1 || true
done
rm -rf "$work/cluster-a" "$work/cluster-b" "$work/cluster-b-data" "$work/backup"
mkdir -p "$work/cluster-a"
"$pg_bin/initdb" -D "$work/cluster-a/data" -U postgres --no-sync -A trust >/dev/null
start_cluster "$work/cluster-a" "$port"
pg_major=$("$pg_bin/psql" -X -At -h 127.0.0.1 -p "$port" -U postgres -d postgres -c "show server_version_num")
[ "$pg_major" -ge 150000 ] || die "PostgreSQL 15 or later is required (partitioned sources); this is $pg_major"
for d in shapes inflight ctl mixed mixedemb mixedpage ring clients keys consts; do sql "$port" postgres -c "create database $d"; done
# The mixed step runs the old release as a role of its own, so the audit tells
# its writes from the candidate's whatever application_name a transaction sets.
sql "$port" postgres -c "create role trellis_old superuser login"

# ---------------------------------------------------------------- prep: shapes
say "building the $old_tag databases"
shapes_expected_live="orders_copy chain1 orders_wide cust_totals cust_join cust_join_left tenant_totals tenant_join ledger_ovf nan_totals nan_join"
if [ "$old_pre020" -eq 1 ]; then
  shapes_grammar_paused="ledger_copy deep deep2"
else
  shapes_grammar_paused=""
fi
shapes_paused="${shapes_grammar_paused:+$shapes_grammar_paused }ord_paused"
sorted_words() { local w; for w in "$@"; do echo "$w"; done | sort | tr '\n' ' '; } # the words, sorted, each followed by a space
# Step 8: definitions only the candidate can run. Each uses a feature,
# overload, argument value or type-rule admission whose release in the
# candidate's .github/feature-floors.txt is after the old release's (a
# candidate-only type admission among them, when the candidate adds one). One
# entry each: the manifest lines it covers (each without its release, an
# admission also without its case, `;` between them), `|`, the target's name,
# `|`, the definition over the shapes tables. The step fails a candidate-only
# manifest line no entry covers. A feature that needs a table the shapes
# schema lacks (a new primary-key or partition-key type) adds one to
# shapes_schema below. An entry whose manifest lines the old release already
# meets is left out for that old release (active_rollback_defs): it stays in
# the list for an older starting point.
rollback_new_defs=(
  "feature TypeRule(Comparison(EnumBesideStringLiteral));admit comparison(Equal, Other(Enum(\"enum:public.e\")), string literal) = Ok(())|tickets_open|TRANSFORM tickets_open FROM tickets SELECT state = 'open' AS is_open"
  "feature TypeRule(Comparison(EnumBesideStringLiteralOther));admit comparison(NotEqual, Other(Enum(\"enum:public.e\")), string literal) = Ok(());admit comparison(IsDistinctFrom, Other(Enum(\"enum:public.e\")), string literal) = Ok(());admit comparison(IsNotDistinctFrom, Other(Enum(\"enum:public.e\")), string literal) = Ok(())|tickets_not_closed|TRANSFORM tickets_not_closed FROM tickets SELECT state <> 'closed' AS open_ish, state IS DISTINCT FROM 'closed' AS d, state IS NOT DISTINCT FROM 'open' AS e"
  "feature NeighbourTypedLiteral|codes_same|TRANSFORM codes_same FROM codes SELECT code = 'ab  ' AS same, COALESCE(code, 'zz  ') AS filled"
  "feature Predicate(Filter)|w_filter|TRANSFORM w_filter FROM orders SELECT amount AS amount WHERE amount > 100"
  "feature Expr(InList)|w_in|TRANSFORM w_in FROM orders SELECT customer_id IN (1, 2, 3) AS hot"
  "feature Expr(Between)|w_btw|TRANSFORM w_btw FROM orders SELECT amount BETWEEN 10 AND 20 AS mid"
  "feature Layout(FloatIntervalSums);feature TypeRule(AggregateAdmission(SumAvgFloat));admit aggregate_admitted(SUM, Float(Float4) typmod -1) = Ok(());admit aggregate_admitted(SUM, Float(Float4) typmod 786438) = Ok(());admit aggregate_admitted(SUM, Float(Float8) typmod -1) = Ok(());admit aggregate_admitted(SUM, Float(Float8) typmod 786438) = Ok(());admit aggregate_admitted(AVG, Float(Float4) typmod -1) = Ok(());admit aggregate_admitted(AVG, Float(Float4) typmod 786438) = Ok(());admit aggregate_admitted(AVG, Float(Float8) typmod -1) = Ok(());admit aggregate_admitted(AVG, Float(Float8) typmod 786438) = Ok(())|f_tot|TRANSFORM f_tot FROM floats GROUP BY g SELECT g AS g, SUM(f4) AS s4, AVG(f4) AS a4, SUM(f8) AS s8, AVG(f8) AS a8"
  "feature TypeRule(Aggregate(AvgInterval));feature TypeRule(AggregateAdmission(SumAvgInterval));admit aggregate(AVG, Other(Interval)) = Some(Other(Interval));admit aggregate_admitted(SUM, Other(Interval) typmod -1) = Ok(());admit aggregate_admitted(SUM, Other(Interval) typmod 786438) = Ok(());admit aggregate_admitted(AVG, Other(Interval) typmod -1) = Ok(());admit aggregate_admitted(AVG, Other(Interval) typmod 786438) = Ok(())|i_tot|TRANSFORM i_tot FROM floats GROUP BY g SELECT g AS g, SUM(d) AS sd, AVG(d) AS ad"
)
# active_rollback_defs: the rollback_new_defs entries that use a feature after
# the old release (some manifest line of the entry is after $old_rel), one per
# line. Without the candidate's manifest it prints them all.
active_rollback_defs() {
  local e ids line
  if [ ! -f "$cand_src/.github/feature-floors.txt" ]; then
    printf '%s\n' "${rollback_new_defs[@]}"
    return
  fi
  ids=$(manifest_ids "$cand_src/.github/feature-floors.txt" "$old_rel")
  for e in ${rollback_new_defs[@]+"${rollback_new_defs[@]}"}; do
    while IFS= read -r line; do
      if grep -qxF -- "$line" <<<"$ids"; then printf '%s\n' "$e"; break; fi
    done < <(echo "${e%%|*}" | tr ';' '\n')
  done
}
# What a release before 0.2.0 says when a later release has migrated the
# database. Its `migrate`, which its `run` and `apply` call first, refuses the
# marker's instance_format_version (2 from the floor migration on, above the 1
# it understands) before its migration runner starts; refinery, which refuses
# an applied migration the binary lacks, would refuse it next.
pre_floor_refusal='written by a newer Trellis|refinery|missing from the filesystem'

shapes_schema=$(cat <<'EOF'
create table customers(id bigint primary key, name text not null, region text);
create table orders(id bigint primary key, customer_id bigint not null, amount numeric(12,2) not null, note text);
create index on orders(customer_id);
create table ledger(id bigint primary key, "order" bigint not null, n bigint not null);
create table nan_orders(id bigint primary key, customer_id bigint not null, amount numeric(12,2) not null, note text);
create index on nan_orders(customer_id);
create type ticket_state as enum ('open', 'closed');
create table tickets(id bigint primary key, state ticket_state not null);
create table codes(id bigint primary key, code character(4));
create table floats(id bigint primary key, g bigint not null, f4 real, f8 double precision, d interval);
create index on floats(g);
create table events(id bigint not null, tenant bigint not null, v bigint not null, primary key (id, tenant)) partition by hash (tenant);
create table events_0 partition of events for values with (modulus 4, remainder 0);
create table events_1 partition of events for values with (modulus 4, remainder 1);
create table events_2 partition of events for values with (modulus 4, remainder 2);
create table events_3 partition of events for values with (modulus 4, remainder 3);
create index on events(tenant);
insert into customers select g, 'c'||g, case when g % 3 = 0 then null else 'r'||(g % 3) end from generate_series(1,50) g;
insert into orders select g, 1 + g % 50, g, 'n' from generate_series(1,2000) g;
insert into ledger select g, g, g % 7 from generate_series(1,100) g;
insert into events select g, g % 20, 1 from generate_series(1,1000) g;
insert into nan_orders values (3000, 7, 10.00, 'n'), (3003, 8, 20.00, 'n');
insert into tickets select g, case when g % 2 = 0 then 'open'::ticket_state else 'closed'::ticket_state end from generate_series(1,10) g;
insert into floats select g, g % 5, g / 3.0, g / 7.0, g * interval '1 minute' from generate_series(1,50) g;
insert into codes select g, case when g % 3 = 0 then null when g % 3 = 1 then 'ab' else 'zz' end from generate_series(1,20) g;
EOF
)
sql "$port" shapes <<<"$shapes_schema"
seed_rows=$((50 + 2000 + 100 + 1000 + 2 + 10 + 20))

deep_chain="n"; for _ in $(seq 1 130); do deep_chain="$deep_chain + 1"; done
deep_nested="n"; for _ in $(seq 1 130); do deep_nested="($deep_nested) + 1"; done
apply_old() { trellis "$port" "$1" "$old_bin" apply "$2" >>"$logs/apply-old.log" 2>&1 || { echo "upgrade-battery: $old_tag refused: $2" >&2; tail -2 "$logs/apply-old.log" >&2; return 1; }; }

# Shapes: plain 1-1, aggregate, JOIN aggregates (inner and LEFT), aggregate and
# JOIN over a hash-partitioned source, a 1-1 with a held key, and the three
# definitions v0.1.0 accepts that the candidate refuses (a bare reserved word;
# an expression nested over 100 levels, as a chain and as parentheses).
apply_old shapes 'TRANSFORM orders_copy FROM orders SELECT amount AS amount, amount + 1 AS plus'
apply_old shapes 'TRANSFORM cust_totals FROM orders GROUP BY customer_id SELECT customer_id AS customer_id, COUNT(*) AS n, SUM(amount) AS total'
apply_old shapes 'TRANSFORM cust_join FROM orders JOIN customers ON orders.customer_id = customers.id GROUP BY customers.region SELECT customers.region AS region, COUNT(*) AS n, SUM(orders.amount) AS total'
apply_old shapes 'TRANSFORM cust_join_left FROM orders LEFT JOIN customers ON orders.customer_id = customers.id GROUP BY customers.region SELECT customers.region AS region, COUNT(*) AS n'
apply_old shapes 'TRANSFORM nan_totals FROM nan_orders GROUP BY customer_id SELECT customer_id AS customer_id, COUNT(*) AS n, SUM(amount) AS total'
apply_old shapes 'TRANSFORM nan_join FROM nan_orders JOIN customers ON nan_orders.customer_id = customers.id GROUP BY customers.region SELECT customers.region AS region, COUNT(*) AS n, SUM(nan_orders.amount) AS total'
apply_old shapes 'TRANSFORM tenant_totals FROM events GROUP BY tenant SELECT tenant AS tenant, COUNT(*) AS n, SUM(v) AS s'
apply_old shapes 'TRANSFORM tenant_join FROM events JOIN customers ON events.tenant = customers.id GROUP BY events.tenant SELECT events.tenant AS tenant, COUNT(*) AS n'
apply_old shapes 'TRANSFORM orders_wide FROM orders SELECT amount AS amount, amount + 2 AS plus2, amount + 3 AS plus3'
apply_old shapes 'TRANSFORM ord_paused FROM orders SELECT note AS note'
apply_old shapes 'TRANSFORM ledger_ovf FROM ledger SELECT n + 9223372036854775000 AS big'
if [ "$old_pre020" -eq 1 ]; then
  apply_old shapes 'TRANSFORM ledger_copy FROM ledger SELECT order AS o'
  apply_old shapes "TRANSFORM deep FROM ledger SELECT $deep_chain AS d"
  apply_old shapes "TRANSFORM deep2 FROM ledger SELECT $deep_nested AS d"
fi

run_bg old-shapes "$port" shapes "$old_bin"
WAIT=240 wait_all "$port" shapes "$old_bin" live orders_copy orders_wide cust_totals cust_join cust_join_left tenant_totals tenant_join ledger_ovf ord_paused nan_totals nan_join ||
  die "the $old_tag definitions did not go live (see $logs/run-old-shapes.log)"
# A chained target needs its upstream live; a column pause and a whole-transform pause.
apply_old shapes 'TRANSFORM chain1 FROM orders_copy SELECT plus AS plus_again'
WAIT=120 wait_all "$port" shapes "$old_bin" live chain1 || die "the chained target did not go live"
apply_old shapes 'PAUSE TRANSFORM orders_wide.plus3'
apply_old shapes 'PAUSE TRANSFORM ord_paused'
pre_col_paused=$(paused_columns "$port" shapes)
[ "$pre_col_paused" = 1 ] || die "the column pause was not recorded"

start_writers "$port" shapes
# NaN in a numeric(p,s) SUM (nan_totals, nan_join): one stays in customer 7's
# group, one comes and goes in customer 8's. v0.1.0 leaves a sum NaN for good,
# v0.1.1 adds a weight per NaN; the candidate's takeover rebuilds both. The rows
# are in a table of their own: a 1-1 shape (orders_copy, orders_wide) that read
# them would hold their keys, as 0.1.x cannot parse 'NaN' in a Rust-evaluated
# calculated field, and a held key stays held across the takeover.
sql "$port" shapes -c "insert into nan_orders values (3001, 7, 'NaN', 'nan'), (3002, 8, 'NaN', 'nan')"
sleep 4
sql "$port" shapes -c "delete from nan_orders where id = 3002"
sql "$port" shapes -c "update ledger set n = 1000 where id = 5"
wait_for 60 "ledger_ovf's held key" held_key_of "$port" shapes ledger_ovf || die "the overflowing key was not quarantined"
[ "$(scalar "$port" shapes "select count(*) from trellis.poison")" = 1 ] || die "expected exactly ledger_ovf's key held, got: $(scalar "$port" shapes "select string_agg(d.target_table || ':' || p.key, ' ') from trellis.poison p join trellis.transform_definitions d on d.id = p.transform_id")"

# Undrained ring segments: stop the draining instance, keep the staging one, keep writing.
stop_run old-shapes
run_bg old-shapes "$port" shapes "$old_bin" --drain-threads 0
sleep 8
ring_before=$(ring_rows "$port" shapes)
pre_shapes_status=$(status_lines "$port" shapes "$old_bin" | tr '\n' ' ')
pre_history=$(history "$port" shapes)
pre_poison=$(scalar "$port" shapes "select count(*) from trellis.poison")
say "taking the backups of the running $old_tag database"
"$pg_bin/pg_basebackup" -h 127.0.0.1 -p "$port" -U postgres -D "$work/backup" -X stream -c fast --no-sync >"$logs/basebackup.log" 2>&1 ||
  die "pg_basebackup failed (see $logs/basebackup.log)"
"$pg_bin/pg_dump" -h 127.0.0.1 -p "$port" -U postgres -Fc -f "$work/shapes.dump" shapes
"$pg_bin/pg_dump" -h 127.0.0.1 -p "$port" -U postgres --schema-only -n public -n trellis -f "$work/structure-schema.sql" shapes
structure_ok=0
if [ -n "$probe_old" ] && probe "$probe_old" "$port" shapes dump-definitions >"$work/structure-definitions.sql" 2>"$logs/dump-definitions.log"; then
  structure_ok=1
fi

# ---------------------------------------------------------------- prep: inflight
sql "$port" inflight <<'EOF'
create table src(id bigint primary key, g bigint not null, v bigint not null);
create index on src(g);
create table big(id bigint primary key, g bigint not null, v bigint not null);
create index on big(g);
insert into src select g, g % 50, g % 100 from generate_series(1,5000) g;
insert into big select g, g % 1000, g from generate_series(1,100000) g;
EOF
seed_rows=$((seed_rows + 5000 + 100000))
apply_old inflight 'TRANSFORM live_ok FROM src GROUP BY g SELECT g AS g, COUNT(*) AS n, SUM(v) AS s'
apply_old inflight 'TRANSFORM rebuild_me FROM src SELECT v + 1 AS v1'
apply_old inflight 'TRANSFORM held_t FROM src SELECT v + 9223372036854775000 AS big'
apply_old inflight 'TRANSFORM paused_t FROM src SELECT v + 2 AS v2'
run_bg old-inflight "$port" inflight "$old_bin"
WAIT=180 wait_all "$port" inflight "$old_bin" live live_ok rebuild_me held_t paused_t || die "the inflight definitions did not go live"
sql "$port" inflight -c "update src set v = 1000 where id = 5"
wait_for 60 "the held key" held_key "$port" inflight || die "the inflight overflowing key was not quarantined"
apply_old inflight 'PAUSE TRANSFORM paused_t'
apply_old inflight 'PAUSE TRANSFORM rebuild_me'
stop_run old-inflight
# Without a drain worker a build starts and never finishes: it stays `backfilling`.
run_bg old-inflight "$port" inflight "$old_bin" --drain-threads 0
apply_old inflight 'TRANSFORM big_agg FROM big GROUP BY g SELECT g AS g, COUNT(*) AS n, SUM(v) AS s'
apply_old inflight 'RESUME TRANSFORM rebuild_me'
wait_for 90 "builds in flight" builds_in_flight "$port" inflight 2 || die "the builds did not start (is a drain worker running?)"
stop_run old-inflight
# Defined with no staging worker running: waiting for capture.
apply_old inflight 'TRANSFORM wait_agg FROM src GROUP BY g SELECT g AS g, COUNT(*) AS n'
pre_inflight_status=$(status_lines "$port" inflight "$old_bin" | tr '\n' ' ')
pre_inflight_poison=$(scalar "$port" inflight "select count(*) from trellis.poison")

# ctl: a database the old CLI created, for the migration control.
sql "$port" ctl -c "create table t(id bigint primary key, v bigint not null)"
apply_old ctl 'TRANSFORM tc FROM t SELECT v AS v2'
pre_ctl_history=$(history "$port" ctl)

# keys: sources the candidate keys differently from a release before 0.2.0
# (docs/upgrading.md): a key with INCLUDE columns, a deferrable primary key,
# and a primary key dropped after define with a unique index left that backs a
# key now (k_uniq) or none (k_none, over a nullable column).
keys_defs="k_inc_copy k_def_tot k_uniq_tot k_uniq_copy k_none_copy"
if want grammar && [ "$old_pre020" -eq 1 ]; then
  sql "$port" keys <<'EOF'
create table k_inc(id bigint, x bigint, v bigint not null, primary key (id) include (x));
create table k_def(id bigint primary key deferrable, v bigint not null);
create index on k_def(v);
create table k_uniq(id bigint primary key, v bigint not null);
create unique index k_uniq_id on k_uniq(id);
create index on k_uniq(v);
create table k_none(id bigint primary key, e text unique, v bigint not null);
insert into k_inc select g, g % 3, g from generate_series(1,200) g;
insert into k_def select g, g % 10 from generate_series(1,200) g;
insert into k_uniq select g, g % 10 from generate_series(1,200) g;
insert into k_none select g, 'e'||g, g from generate_series(1,200) g;
EOF
  seed_rows=$((seed_rows + 800))
  apply_old keys 'TRANSFORM k_inc_copy FROM k_inc SELECT v AS v'
  apply_old keys 'TRANSFORM k_def_tot FROM k_def GROUP BY v SELECT v AS v, COUNT(*) AS n'
  apply_old keys 'TRANSFORM k_uniq_tot FROM k_uniq GROUP BY v SELECT v AS v, COUNT(*) AS n'
  apply_old keys 'TRANSFORM k_uniq_copy FROM k_uniq SELECT v AS v'
  apply_old keys 'TRANSFORM k_none_copy FROM k_none SELECT v AS v'
  run_bg old-keys "$port" keys "$old_bin"
  # shellcheck disable=SC2086
  WAIT=120 wait_all "$port" keys "$old_bin" live $keys_defs || die "the keys definitions did not go live (see $logs/run-old-keys.log)"
  sql "$port" keys -c "alter table k_uniq drop constraint k_uniq_pkey" -c "alter table k_none drop constraint k_none_pkey"
  sql "$port" keys -c "update k_inc set v = v + 1 where id <= 20" -c "update k_def set v = (v + 1) % 10 where id <= 20" \
    -c "update k_uniq set v = (v + 1) % 10 where id <= 20" -c "update k_none set v = v + 1 where id <= 20"
  sleep 5
  pre_keys_status=$(status_lines "$port" keys "$old_bin" | tr '\n' ' ')
  stop_run old-keys
fi

# consts: columns named null and false, which a release before 0.2.0 read
# bare as names. The candidate reads a bare null/false as a literal in new text
# and must keep reading the column in these stored definitions (ADR-0018).
consts_defs="cn_copy cn_coalesce cf_copy"
consts_diff() { # the rows where a target differs from Postgres's reading of the column
  scalar "$port" consts "select (select count(*) from ((select id, \"null\" from c except select id, x from cn_copy) union all (select id, x from cn_copy except select id, \"null\" from c)) d)
    + (select count(*) from ((select id, coalesce(\"null\", a) from c except select id, x from cn_coalesce) union all (select id, x from cn_coalesce except select id, coalesce(\"null\", a) from c)) d)
    + (select count(*) from ((select id, \"false\" from c except select id, x from cf_copy) union all (select id, x from cf_copy except select id, \"false\" from c)) d)"
}
consts_converged() { [ "$(consts_diff 2>/dev/null)" = 0 ]; }
if want grammar && [ "$old_pre020" -eq 1 ]; then
  sql "$port" consts <<'EOF2'
create table c(id bigint primary key, a bigint, "null" bigint, "false" boolean);
insert into c select g, g, case when g % 4 = 0 then null else 10 * g end, g % 2 = 0 from generate_series(1,200) g;
EOF2
  seed_rows=$((seed_rows + 200))
  apply_old consts 'TRANSFORM cn_copy FROM c SELECT null AS x'
  apply_old consts 'TRANSFORM cn_coalesce FROM c SELECT COALESCE(null, a) AS x'
  apply_old consts 'TRANSFORM cf_copy FROM c SELECT false AS x'
  run_bg old-consts "$port" consts "$old_bin"
  # shellcheck disable=SC2086
  WAIT=120 wait_all "$port" consts "$old_bin" live $consts_defs || die "the consts definitions did not go live (see $logs/run-old-consts.log)"
  wait_for 60 "$old_tag's consts targets to equal the columns" consts_converged || die "$old_tag's consts targets do not read the columns: $(consts_diff) rows differ"
  stop_run old-consts
fi

# checks: definitions the old release accepted that parse under the candidate
# but fail one of its define-time checks (docs/upgrading.md): a chain of
# calculated fields too long to inline, which a fresh define refuses. The
# takeover re-parses stored text and does not run those checks again, so the
# chains run and equal Postgres. Out-of-range constants, which the candidate
# defines too and fails at run time, are in the case for the takeover itself:
# at the takeover they stay as the old release left them (status, held keys and
# target rows; the old release quarantines the whole definition once enough
# keys fail) and none is paused as a refusal. Rows that arrive later follow the
# candidate's rules, not the old release's, so the step adds none to them. A definition the old release refuses itself is no upgrade case and
# is left out.
checks_consts=""   # the constant definitions the old release accepted
checks_chains=""   # "<name>:<length>" per accepted chain
checks_old_refused=""
checks_defs=""
checks_pre=""      # checks_snapshot as the old release leaves it
checks_texts=""    # "<name>|<definition text>" per chain, for the fresh-define control
checks_literal() { printf '1%0*d.0' "$1" 0; } # a decimal literal: 1, then $1 zeros
checks_chain_text() { # length: a, then each field reads the one before
  local n=$1 s="a AS f0" i
  for i in $(seq 1 $((n - 1))); do s="$s, f$((i - 1)) + 1 AS f$i"; done
  echo "$s"
}
checks_held() { # target: keys held for the definition
  scalar "$port" checks "select count(*) from trellis.poison p join trellis.transform_definitions d on d.id = p.transform_id where d.target_table = 'public.$1'"
}
checks_snapshot() { # per constant definition: its status, keys held, rows in its target
  local n
  for n in $checks_consts $checks_bdefs; do
    echo "$n $(stored_status "$port" checks "$n") held=$(checks_held "$n") rows=$(scalar "$port" checks "select count(*) from $n")"
  done
}
checks_chain_diff() { # name length: rows where the last field differs from a + length - 1
  local last=$(($2 - 1))
  scalar "$port" checks "select count(*) from ((select id, a + $last from k except select id, f$last from $1) union all (select id, f$last from $1 except select id, a + $last from k)) d"
}
checks_chains_converged() {
  local c
  for c in $checks_chains; do [ "$(checks_chain_diff "${c%%:*}" "${c##*:}" 2>/dev/null)" = 0 ] || return 1; done
}
if want grammar; then
  sql "$port" postgres -c "create database checks"
  sql "$port" checks <<'EOF3'
create table k(id bigint primary key, a bigint not null, r real, f double precision);
create table kb(id bigint primary key, a bigint not null, r real);
insert into kb select g, g, g from generate_series(1,50) g;
EOF3
  seed_rows=$((seed_rows + 50 + 10 + 5 + 10))
  for kv in "ck_int:SELECT 2147483647 + 1 AS x" "ck_big:SELECT 9223372036854775807 + 1 AS x" \
    "ck_real:SELECT COALESCE(r, $(checks_literal 39)) AS x" "ck_f8:SELECT COALESCE(f, 1$(printf '%0400d' 0).0) AS x"; do
    if apply_old checks "TRANSFORM ${kv%%:*} FROM k ${kv#*:}"; then
      checks_consts="$checks_consts ${kv%%:*}"
    else checks_old_refused="$checks_old_refused ${kv%%:*}"; fi
  done
  for n in 51 120; do
    if apply_old checks "TRANSFORM ck_chain$n FROM k SELECT $(checks_chain_text "$n")"; then
      checks_chains="$checks_chains ck_chain$n:$n"
      checks_texts="${checks_texts}ck_chain$n|FROM k SELECT $(checks_chain_text "$n")"$'\n'
    else checks_old_refused="$checks_old_refused ck_chain$n"; fi
  done
  # The same constants over a table that has rows at define: the old release's
  # first build fails and the whole definition is quarantined, not live.
  checks_bdefs=""
  for kv in "ckb_int:SELECT 2147483647 + 1 AS x" "ckb_real:SELECT COALESCE(r, $(checks_literal 39)) AS x"; do
    if apply_old checks "TRANSFORM ${kv%%:*} FROM kb ${kv#*:}"; then checks_bdefs="$checks_bdefs ${kv%%:*}"
    else checks_old_refused="$checks_old_refused ${kv%%:*}"; fi
  done
  checks_defs="$checks_consts"
  for c in $checks_chains; do checks_defs="$checks_defs ${c%%:*}"; done
  if [ -n "${checks_defs// /}" ]; then
    run_bg old-checks "$port" checks "$old_bin"
    # shellcheck disable=SC2086
    WAIT=120 wait_all "$port" checks "$old_bin" live $checks_defs || die "the checks definitions did not go live (see $logs/run-old-checks.log)"
    # Rows arrive after the definitions are live: the constants quarantine each key.
    # (r and f are null: a COALESCE literal is only cast for a row that takes it, and
    # ten keys stay under the fuse that quarantines a whole definition.)
    sql "$port" checks -c "insert into k select g, g, null, null from generate_series(1,10) g"
    # What the old release leaves the constants in is what the takeover must keep.
    wait_for 60 "$old_tag to hold a key" held_key "$port" checks || die "$old_tag held no key of the constant definitions"
    sleep 10
    checks_pre=$(checks_snapshot)
    wait_for 60 "$old_tag's chains to equal Postgres" checks_chains_converged ||
      die "$old_tag's chains differ from Postgres"
    stop_run old-checks
  fi
fi

# clients: built and run by the old CLI only, for the manual client step; the
# candidate never opens it, so the old client opens it first.
if want clients; then
  sql "$port" clients -c "create table c(id bigint primary key, g bigint not null, v bigint not null)" -c "create index on c(g)" \
    -c "insert into c select g, g % 10, g from generate_series(1,1000) g"
  seed_rows=$((seed_rows + 1000))
  apply_old clients 'TRANSFORM c_copy FROM c SELECT v + 1 AS v1'
  apply_old clients 'TRANSFORM c_agg FROM c GROUP BY g SELECT g AS g, COUNT(*) AS n, SUM(v) AS s'
  run_bg old-clients "$port" clients "$old_bin"
  WAIT=120 wait_all "$port" clients "$old_bin" live c_copy c_agg || die "the clients definitions did not go live"
  stop_run old-clients
fi

# ---------------------------------------------------------------- the upgrade
say "upgrading: stop $old_tag, start the candidate (writers keep running)"
stop_run old-shapes
run_bg new-shapes "$port" shapes "$candidate_bin"
# The inflight database is taken over by an embedded application's worker
# (the probe's `worker`), which never calls `migrate`: it runs the pending
# migrations itself as it takes over (ADR-0023 rule 3), with builds, a
# rebuild, a pause and a held key in flight. Without the probe, `trellis run`.
if [ -n "$probe_new" ]; then
  worker_bg new-inflight "$port" inflight "$probe_new" live_ok
  inflight_candidate="an embedded candidate worker with no migrate step"
else
  run_bg new-inflight "$port" inflight "$candidate_bin"
  inflight_candidate="the candidate's trellis run (the probe does not build against the candidate)"
fi
! want grammar || [ "$old_pre020" -eq 0 ] || run_bg new-keys "$port" keys "$candidate_bin"
! want grammar || [ "$old_pre020" -eq 0 ] || run_bg new-consts "$port" consts "$candidate_bin"
sleep 8
stop_writers
# The stored statuses read live before the claim; wait for it on both databases.
wait_for 120 "the candidate's claim on shapes" owner_is "$port" shapes "$cand_ver" ||
  record FAIL upgrade "the candidate did not claim shapes within 120 s (owner $(scalar "$port" shapes "select coalesce(attached_version, 'none') from trellis.trellis_instance"))"
wait_for 120 "the candidate's claim on inflight" owner_is "$port" inflight "$cand_ver" ||
  record FAIL upgrade "$inflight_candidate did not claim inflight within 120 s (owner $(scalar "$port" inflight "select coalesce(attached_version, 'none') from trellis.trellis_instance"))"
live_shapes=$shapes_expected_live
WAIT=240 wait_all "$port" shapes "$candidate_bin" live $live_shapes || true
WAIT=240 wait_all "$port" inflight "$candidate_bin" live live_ok rebuild_me held_t big_agg wait_agg || true
post_shapes_status=$(status_lines "$port" shapes "$candidate_bin" | tr '\n' ' ')
post_inflight_status=$(status_lines "$port" inflight "$candidate_bin" | tr '\n' ' ')
echo "ring rows in flight when $old_tag stopped: $ring_before; writer iterations: $writer_iters"
echo "shapes   before: $pre_shapes_status"
echo "shapes   after:  $post_shapes_status"
echo "inflight before: $pre_inflight_status"
echo "inflight after:  $post_inflight_status"

# ---------------------------------------------------------------- the steps
check_self() { # port db label targets...: self_check each with the candidate's probe (PROBE= another)
  local p=$1 d=$2 label=$3 out; shift 3
  local b=${PROBE-$probe_new}
  if [ -z "$b" ]; then record SKIP "$label" "the probe does not build against ${PROBE+$old_tag}${PROBE-the candidate}"; return 0; fi
  if out=$(probe "$b" "$p" "$d" self-check "$@" 2>&1); then
    if grep -q 'held_keys=[1-9]' <<<"$out"; then
      record FAIL "$label" "self_check converged but a key is held: $(grep 'held_keys=[1-9]' <<<"$out" | head -1)"
    else
      record PASS "$label" "self_check clean on $* ($(grep -o 'rows_compared=[0-9]*' <<<"$out" | tr '\n' ' '))"
    fi
  else
    record FAIL "$label" "self_check: $(echo "$out" | tr '\n' ';')"
  fi
}
missing_status() { # port db bin status names...: the names not at that status
  local p=$1 d=$2 b=$3 want=$4 n got out=""; shift 4
  got=$(status_lines "$p" "$d" "$b")
  for n in "$@"; do grep -qx "$n=$want" <<<"$got" || out="$out $n($(sed -n "s/^$n=//p" <<<"$got"))"; done
  echo "$out"
}

if want migrations; then
  say "1. migrations"
  # The old build's migration files: with --old-src, its checkout's commit
  # (the tree the old build came from, tagged or not); otherwise the tag's.
  mig_ref=""
  if [ -n "$old_src_dir" ]; then
    if c=$(git -C "$old_src_dir" rev-parse -q --verify HEAD 2>/dev/null) &&
      git -C "$cand_src" rev-parse -q --verify "$c^{commit}" >/dev/null 2>&1; then mig_ref=$c; fi
  elif git -C "$cand_src" rev-parse -q --verify "$old_tag^{commit}" >/dev/null 2>&1; then mig_ref=$old_tag
  fi
  if [ -n "$mig_ref" ]; then
    # The candidate's files as they are on disk (a directory candidate may hold
    # uncommitted or untracked migrations), against the tag's.
    old_mig_n=$(git -C "$cand_src" ls-tree --name-only "$mig_ref" trellis/migrations/ | wc -l | tr -d ' ')
    # Every file the tag shipped must be unchanged; files the candidate adds
    # are new migrations (for 0.2.0, V9), reported for the release notes.
    mig_changed=$(git -C "$cand_src" diff --name-status --diff-filter=a "$mig_ref" -- trellis/migrations | tr '\t' ' ' | tr '\n' ';')
    mig_added=$( (git -C "$cand_src" diff --name-only --diff-filter=A "$mig_ref" -- trellis/migrations; git -C "$cand_src" ls-files --others --exclude-standard -- trellis/migrations) | grep . | xargs -r -n1 basename | sort -V | tr '\n' ' ')
    if [ "$old_mig_n" -eq 0 ]; then
      record FAIL migrations "$old_tag has no files in trellis/migrations: the script's migrations path is out of date, so nothing was compared"
    elif [ -n "$mig_changed" ]; then
      record FAIL migrations "the candidate changes or removes migrations $old_tag shipped: $mig_changed"
    else
      record PASS migrations "the $old_mig_n migration files of $old_tag are byte-identical at the candidate"
      [ -z "$mig_added" ] ||
        record INFO migrations "the candidate adds migrations: ${mig_added% } (the upgrade path runs them; the downgrade and rollback steps cover going back to $old_tag)"
    fi
  else
    record SKIP migrations "the candidate checkout does not have the old build's commit (${old_src_dir:+the HEAD of $old_src_dir}${old_src_dir:-tag $old_tag}), so its migration files were not compared"
  fi
  post_history=$(history "$port" shapes)
  pre_n=$(wc -l <<<"$pre_history" | tr -d ' ')
  if [ "$(head -n "$pre_n" <<<"$post_history")" = "$pre_history" ]; then
    new_n=$(( $(wc -l <<<"$post_history") - pre_n ))
    record PASS migrations "history rows unchanged after the candidate opened the database ($pre_n rows, $new_n added)"
  else
    record FAIL migrations "history rows changed: before=[$(tr '\n' ' ' <<<"$pre_history")] after=[$(tr '\n' ' ' <<<"$post_history")]"
  fi
  # The control: the same open, after one stored checksum is altered, must refuse.
  stop_run new-shapes; stop_run new-inflight
  sql "$port" postgres -c "create database ctl_bad template ctl"
  sql "$port" ctl_bad -c "update trellis.refinery_schema_history set checksum = (checksum::numeric + 1)::text where version = 3"
  ctl_out=$(trellis "$port" ctl_bad "$candidate_bin" apply 'PAUSE TRANSFORM tc' 2>&1) && ctl_rc=0 || ctl_rc=$?
  if [ "$ctl_rc" -ne 0 ] && grep -qi 'different than\|checksum\|divergent' <<<"$ctl_out"; then
    record PASS migrations "control: the candidate refuses a database whose V3 checksum was altered ($(head -c 120 <<<"$ctl_out"))"
  else
    record FAIL migrations "control: the candidate did not refuse an altered checksum (rc=$ctl_rc): $ctl_out"
  fi
  ctl_ok=$(trellis "$port" ctl "$candidate_bin" apply 'PAUSE TRANSFORM tc' 2>&1) && ctl_ok_rc=0 || ctl_ok_rc=$?
  ctl_history=$(history "$port" ctl)
  if [ "$ctl_ok_rc" -eq 0 ] && [ "$(head -n "$(wc -l <<<"$pre_ctl_history")" <<<"$ctl_history")" = "$pre_ctl_history" ]; then
    record PASS migrations "the candidate opens an unaltered $old_tag-created database through the CLI, leaves its history rows alone and adds $(( $(wc -l <<<"$ctl_history") - $(wc -l <<<"$pre_ctl_history") )) ($ctl_ok)"
  else
    record FAIL migrations "the candidate refused an unaltered database: $ctl_ok"
  fi
  run_bg new-shapes "$port" shapes "$candidate_bin"
  run_bg new-inflight "$port" inflight "$candidate_bin"
  sleep 3
else
  record SKIP migrations "not selected"
fi

if want definitions; then
  say "2. live definitions of every shape"
  [ "${ring_before:-0}" -gt 0 ] && [ "$writer_iters" -gt 0 ] &&
    record PASS definitions "the candidate took over $ring_before ring rows $old_tag had not drained, with writers running ($writer_iters writer iterations)" ||
    record FAIL definitions "precondition: no undrained ring rows ($ring_before) or no writer iterations ($writer_iters) at the upgrade, so the takeover was not exercised"
  bad=$(missing_status "$port" shapes "$candidate_bin" live $live_shapes)
  if [ -z "$bad" ]; then record PASS definitions "live after the upgrade: $live_shapes"
  else record FAIL definitions "not live after the upgrade:$bad"; fi
  unexpected=$(status_lines "$port" shapes "$candidate_bin" | grep -E '=(paused|quarantined)$' | sed 's/=.*//' | sort | tr '\n' ' ')
  expected_paused=$(tr ' ' '\n' <<<"$shapes_paused" | sort | tr '\n' ' ')
  if [ "$unexpected" = "$expected_paused" ]; then
    record PASS definitions "paused after the upgrade: exactly the expected set ($expected_paused)"
  else
    record FAIL definitions "paused after the upgrade: [$unexpected], expected [$expected_paused]"
  fi
  [ "$(scalar "$port" shapes "select count(*) from trellis.poison")" = "$pre_poison" ] &&
    record PASS definitions "the held key is still held ($pre_poison)" ||
    record FAIL definitions "held keys: $(scalar "$port" shapes "select count(*) from trellis.poison") after, $pre_poison before"
  [ "$(paused_columns "$port" shapes)" = "$pre_col_paused" ] && [ "$pre_col_paused" = 1 ] &&
    record PASS definitions "the paused column (orders_wide.plus3) is still paused" ||
    record FAIL definitions "the paused column: $(paused_columns "$port" shapes) after the upgrade, $pre_col_paused before"
  # An oracle that does not use self_check: recompute two targets from the sources.
  diff_rows=$(scalar "$port" shapes "select count(*) from ((select customer_id, count(*)::bigint, sum(amount) from orders group by 1 except select customer_id, n, total from cust_totals) union all (select customer_id, n, total from cust_totals except select customer_id, count(*)::bigint, sum(amount) from orders group by 1)) d")
  diff_copy=$(scalar "$port" shapes "select count(*) from ((select id, amount, amount + 1 from orders except select id, amount, plus from orders_copy) union all (select id, amount, plus from orders_copy except select id, amount, amount + 1 from orders)) d")
  diff_nan=$(scalar "$port" shapes "select count(*) from ((select customer_id, count(*)::bigint, sum(amount) from nan_orders group by 1 except select customer_id, n, total from nan_totals) union all (select customer_id, n, total from nan_totals except select customer_id, count(*)::bigint, sum(amount) from nan_orders group by 1)) d")
  [ "$diff_rows" = 0 ] && [ "$diff_copy" = 0 ] && [ "$diff_nan" = 0 ] &&
    record PASS definitions "independent recompute: cust_totals, orders_copy and nan_totals (a NaN in two groups) equal their sources" ||
    record FAIL definitions "independent recompute differs: cust_totals $diff_rows rows, orders_copy $diff_copy rows, nan_totals $diff_nan rows"
  check_self "$port" shapes definitions orders_copy chain1 orders_wide cust_totals cust_join cust_join_left tenant_totals tenant_join nan_totals nan_join
  held_out=$(probe "${probe_new:-/nonexistent}" "$port" shapes self-check ledger_ovf 2>&1 || true)
  grep -q 'held_keys=1' <<<"$held_out" &&
    record PASS definitions "ledger_ovf's self_check reports its held key ($(head -c 110 <<<"$held_out"))" ||
    record FAIL definitions "ledger_ovf's self_check does not report the held key: $held_out"
else
  record SKIP definitions "not selected"
fi

# keys_grammar: the keys database (prep: keys). Each source the candidate keys
# differently pauses naming the table and the remedy, and the remedy works; a
# dropped primary key whose unique index backs a key now keeps running, with
# that key written into the stored definition as KEY (...).
keys_grammar() {
  local p=$port d=keys n pat st reason
  echo "keys before the upgrade: $pre_keys_status"
  WAIT=120 wait_all "$p" "$d" "$candidate_bin" live k_uniq_tot k_uniq_copy || true
  for n in k_uniq_tot k_uniq_copy; do
    st=$(stored_status "$p" "$d" "$n")
    reason=$(scalar "$p" "$d" "select definition_text from trellis.transform_definitions where target_table = 'public.$n'")
    if [ "$st" = live ] && grep -qiE 'KEY \(id\)' <<<"$reason"; then
      record PASS grammar "$n (its source's primary key dropped, a unique index over it left) keeps running, its definition now with KEY (id)"
    else
      record FAIL grammar "$n is '$st', definition: ${reason:0:160}; reason: $(failure_reason "$p" "$d" "$n" | head -c 200)"
    fi
  done
  for kv in 'k_inc_copy|INCLUDE|include' 'k_def_tot|deferrable' 'k_none_copy|has no primary key'; do
    n=${kv%%|*}; pat=${kv#*|}
    wait_for 60 "$n to pause" paused_with "$p" "$d" "$n" "$pat" || true
    st=$(stored_status "$p" "$d" "$n")
    reason=$(failure_reason "$p" "$d" "$n")
    if [ "$st" = paused ] && grep -qE "$pat" <<<"$reason" && grep -q RESUME <<<"$reason"; then
      record PASS grammar "$n pauses naming the remedy: ${reason:0:150}..."
    else
      record FAIL grammar "$n is '$st' (reason: ${reason:-none})"
    fi
  done
  # The remedies: RESUME (INCLUDE); recreate the key not deferrable, RESUME;
  # add the primary key, RESUME.
  if rem=$(sql "$p" "$d" -c "alter table k_def drop constraint k_def_pkey, add primary key (id)" \
      -c "alter table k_none add primary key (id)" 2>&1 &&
    trellis "$p" "$d" "$candidate_bin" apply 'RESUME TRANSFORM k_inc_copy' 2>&1 &&
    trellis "$p" "$d" "$candidate_bin" apply 'RESUME TRANSFORM k_def_tot' 2>&1 &&
    trellis "$p" "$d" "$candidate_bin" apply 'RESUME TRANSFORM k_none_copy' 2>&1); then
    sql "$p" "$d" -c "update k_inc set v = v + 1 where id > 180" -c "update k_def set v = (v + 1) % 10 where id > 180" \
      -c "update k_uniq set v = (v + 1) % 10 where id > 180" -c "update k_none set v = v + 1 where id > 180"
    # shellcheck disable=SC2086
    if WAIT=120 wait_all "$p" "$d" "$candidate_bin" live $keys_defs; then
      record PASS grammar "the key remedies (RESUME; a non-deferrable key, RESUME; a primary key, RESUME) bring each back to live"
      # shellcheck disable=SC2086
      check_self "$p" "$d" grammar $keys_defs
    else
      record FAIL grammar "after the key remedies, not live:$(missing_status "$p" "$d" "$candidate_bin" live $keys_defs)"
    fi
  else
    record FAIL grammar "a key remedy did not apply: $(tr '\n' ' ' <<<"$rem" | cut -c1-300)"
  fi
  stop_run new-keys
}

# consts_grammar: the consts database (prep: consts). Each definition reading a
# column named null or false bare keeps reading the column after changes,
# compared against Postgres, not only self_check; the same text defined now
# reads the literal and is stamped grammar 2.
consts_grammar() {
  local p=$port d=consts diff v
  # shellcheck disable=SC2086
  if ! WAIT=120 wait_all "$p" "$d" "$candidate_bin" live $consts_defs; then
    record FAIL grammar "the consts definitions are not live:$(missing_status "$p" "$d" "$candidate_bin" live $consts_defs)"
    stop_run new-consts
    return
  fi
  sql "$p" "$d" -c "update c set \"null\" = \"null\" + 1, a = a + 1, \"false\" = not \"false\" where id <= 50" \
    -c "update c set \"null\" = null where id between 51 and 60" \
    -c "insert into c select g, g, 10 * g, g % 3 = 0 from generate_series(201, 250) g"
  if wait_for 60 "the consts targets to equal the columns" consts_converged; then
    record PASS grammar "stored null AS x, COALESCE(null, a) AS x and false AS x keep reading the columns named null and false, compared against Postgres"
  else
    diff=$(consts_diff)
    record FAIL grammar "a stored definition reading a column named null or false bare reads something else: $diff rows differ from Postgres"
  fi
  # shellcheck disable=SC2086
  check_self "$p" "$d" grammar $consts_defs
  if trellis "$p" "$d" "$candidate_bin" apply 'TRANSFORM cn_fresh FROM c SELECT COALESCE(null, a) AS x' >/dev/null 2>&1 &&
    WAIT=120 wait_all "$p" "$d" "$candidate_bin" live cn_fresh; then
    v=$(scalar "$p" "$d" "select grammar_version from trellis.transform_definitions where target_table = 'public.cn_fresh'")
    diff=$(scalar "$p" "$d" "select count(*) from ((select id, a from c except select id, x from cn_fresh) union all (select id, x from cn_fresh except select id, a from c)) d")
    if [ "$v" = 2 ] && [ "$diff" = 0 ]; then
      record PASS grammar "COALESCE(null, a) defined now reads the literal, stamped grammar 2"
    else
      record FAIL grammar "COALESCE(null, a) defined now: grammar_version $v, $diff rows differ from a"
    fi
  else
    record FAIL grammar "COALESCE(null, a) defined now did not go live: $(status_of "$p" "$d" "$candidate_bin" cn_fresh)"
  fi
  stop_run new-consts
}

# checks_grammar: the checks database (prep: checks). The takeover re-parses
# stored text and does not run the define-time checks again: a chain a fresh
# define refuses keeps running. At the takeover the constants (which define
# now) keep the status, held keys and target rows the old release left them
# with and are not paused as a refusal; the chains stay live and equal
# Postgres after changes. No remedy is asserted: none is prescribed.
checks_grammar() {
  local p=$port d=checks line n c bad="" refused="" diff="" post chains=""
  if [ -z "${checks_defs// /}" ]; then
    record SKIP grammar "$old_tag refuses every definition of the define-time-check cases itself:$checks_old_refused"
    return
  fi
  [ -z "$checks_old_refused" ] || record INFO grammar "$old_tag refuses itself, so not upgrade cases:$checks_old_refused"
  for c in $checks_chains; do chains="$chains ${c%%:*}"; done
  run_bg new-checks "$p" "$d" "$candidate_bin"
  # No chain: the old release refused them all (wait_all needs a name).
  # shellcheck disable=SC2086
  if [ -n "${chains// /}" ] && ! WAIT=120 wait_all "$p" "$d" "$candidate_bin" live $chains; then
    record FAIL grammar "calculated-field chains $old_tag accepted are not live after the takeover:$(missing_status "$p" "$d" "$candidate_bin" live $chains)"
    stop_run new-checks
    return
  fi
  # Control: a fresh define of a chain's text is refused, so the chains are cases of this check.
  while IFS='|' read -r n line; do
    [ -n "$n" ] || continue
    if trellis "$p" "$d" "$candidate_bin" apply "TRANSFORM ${n}_fresh $line" >/dev/null 2>&1; then
      bad="$bad $n"
      trellis "$p" "$d" "$candidate_bin" apply "DROP TRANSFORM ${n}_fresh" >/dev/null 2>&1 || true
    else refused="$refused $n"; fi
  done <<<"$checks_texts"
  [ -z "$bad" ] || record INFO grammar "the candidate now accepts these in a fresh define, so they are no longer cases of this check:$bad"
  # At the takeover the constants keep the state the old release left them in:
  # not paused as a refusal, status, held keys and target rows as before. (The old
  # release's state depends on whether the table had rows at define.) Read before
  # any row changes: rows that arrive later follow the candidate's rules.
  sleep 10
  post=$(checks_snapshot)
  bad=""
  for n in $checks_consts $checks_bdefs; do paused_with "$p" "$d" "$n" 'refused by this release' && bad="$bad $n"; done
  if [ -n "${checks_consts// /}${checks_bdefs// /}" ]; then
    if [ "$post" = "$checks_pre" ] && [ -z "$bad" ]; then
      record PASS grammar "stored constants out of range keep the state $old_tag left them in, none paused as refused: $(echo "$post" | tr '\n' ';')"
    else
      record FAIL grammar "stored constants out of range changed at the takeover: before [$(echo "$checks_pre" | tr '\n' ';')] after [$(echo "$post" | tr '\n' ';')]${bad:+, paused as refused:$bad}"
    fi
  fi
  # Changes after the takeover reach the chains.
  sql "$p" "$d" -c "update k set a = a + 5 where id <= 5" \
    -c "insert into k select g, g, null, null from generate_series(11, 20) g"
  if [ -n "${chains// /}" ]; then
    if wait_for 60 "the chains to equal Postgres" checks_chains_converged; then
      record PASS grammar "after the takeover, calculated-field chains ($(for c in $checks_chains; do printf '%s ' "${c##*:}"; done)fields) stay live and equal Postgres after updates and inserts; a fresh define of the same text is refused:${refused:- none}"
    else
      for c in $checks_chains; do diff="$diff ${c%%:*}=$(checks_chain_diff "${c%%:*}" "${c##*:}")"; done
      record FAIL grammar "a stored chain differs from Postgres after the takeover (rows differing):$diff"
    fi
    # shellcheck disable=SC2086
    check_self "$p" "$d" grammar $chains
  fi
  stop_run new-checks
}

if want grammar; then
  say "3. definitions the candidate refuses that $old_tag accepted"
  if [ "$old_pre020" -eq 1 ]; then
    for n in ledger_copy deep deep2; do
      st=$(stored_status "$port" shapes "$n")
      reason=$(failure_reason "$port" shapes "$n")
      if [ "$st" = paused ] && grep -qi 'drop the transform and define it again' <<<"$reason"; then
        record PASS grammar "$n pauses with a remedy: $(echo "$reason" | sed 's/.*refused by this release: //' | cut -c1-110)..."
      else
        record FAIL grammar "$n is '$st' (reason: ${reason:-none})"
      fi
    done
    # The remedy: drop, define again in the current grammar.
    if rem=$(trellis "$port" shapes "$candidate_bin" apply 'DROP TRANSFORM ledger_copy' 2>&1 &&
      trellis "$port" shapes "$candidate_bin" apply 'TRANSFORM ledger_copy FROM ledger SELECT ledger.order AS o' 2>&1 &&
      trellis "$port" shapes "$candidate_bin" apply 'DROP TRANSFORM deep' 2>&1 &&
      trellis "$port" shapes "$candidate_bin" apply 'TRANSFORM deep FROM ledger SELECT n + 1 + 1 AS d' 2>&1 &&
      trellis "$port" shapes "$candidate_bin" apply 'DROP TRANSFORM deep2' 2>&1 &&
      trellis "$port" shapes "$candidate_bin" apply 'TRANSFORM deep2 FROM ledger SELECT (n + 1) + 1 AS d' 2>&1); then
      if WAIT=120 wait_all "$port" shapes "$candidate_bin" live ledger_copy deep deep2; then
        record PASS grammar "the remedy (drop, define again with ledger.order / a shorter expression) goes live"
        check_self "$port" shapes grammar ledger_copy deep deep2
      else
        record FAIL grammar "the redefined transforms did not go live: $(status_lines "$port" shapes "$candidate_bin" | grep -E 'ledger_copy|deep' | tr '\n' ' ')"
      fi
    else
      record FAIL grammar "the remedy did not apply: $rem"
    fi
    keys_grammar
    consts_grammar
  else
    record INFO grammar "$old_tag refuses the bare reserved word, nesting over 100 and a deferrable key itself and reads bare null/false as literals (grammar 2), so the reserved-word, nesting, keys and consts cases are not upgrade cases from it; skipped"
  fi
  checks_grammar
  record MANUAL grammar "not exercised: an index over more than 32 key columns, a table over 1600 columns ($old_tag cannot build either here), and any refusal added after this script; see the runbook"
else
  record SKIP grammar "not selected"
fi

if want inflight; then
  say "4. work in flight at the upgrade"
  echo "before: $pre_inflight_status"
  record INFO inflight "taken over by $inflight_candidate"
  pre_bad=""
  for kv in big_agg=backfilling rebuild_me=backfilling wait_agg=waiting_to_backfill paused_t=paused; do
    case " $pre_inflight_status " in *" $kv "*) ;; *) pre_bad="$pre_bad $kv" ;; esac
  done
  [ -z "$pre_bad" ] &&
    record PASS inflight "before the upgrade: big_agg and rebuild_me mid-build, wait_agg waiting for capture, paused_t paused" ||
    record FAIL inflight "precondition: before the upgrade, expected$pre_bad; was $pre_inflight_status"
  bad=$(missing_status "$port" inflight "$candidate_bin" live live_ok rebuild_me held_t big_agg wait_agg)
  [ -z "$bad" ] && record PASS inflight "continued to live: big_agg (was mid-build), rebuild_me (was mid-rebuild), wait_agg (waiting for capture), live_ok, held_t" ||
    record FAIL inflight "did not continue to live:$bad"
  [ "$(status_of "$port" inflight "$candidate_bin" paused_t)" = paused ] &&
    record PASS inflight "paused_t stays paused" || record FAIL inflight "paused_t is $(status_of "$port" inflight "$candidate_bin" paused_t)"
  [ "$(scalar "$port" inflight "select count(*) from trellis.poison")" = "$pre_inflight_poison" ] &&
    record PASS inflight "the held key is still held ($pre_inflight_poison)" || record FAIL inflight "held keys changed from $pre_inflight_poison"
  check_self "$port" inflight inflight live_ok rebuild_me big_agg wait_agg
  record INFO inflight "the fuse-tripped status 'quarantined' is not produced by this script; the held key stands for quarantine"
else
  record SKIP inflight "not selected"
fi

# Writers are stopped; the candidate stays up on shapes and inflight until the end.

if want structure; then
  say "5a. structure.sql from $old_tag"
  if [ "$structure_ok" -ne 1 ]; then
    record SKIP structure "the $old_tag probe (dump_definitions_sql) did not build or run; see $logs/dump-definitions.log"
  else
    sql "$port" postgres -c "create database loaded"
    sed 's/^CREATE SCHEMA public;/CREATE SCHEMA IF NOT EXISTS public;/' "$work/structure-schema.sql" | sql "$port" loaded >"$logs/structure-load.log" 2>&1 &&
      sql "$port" loaded -f "$work/structure-definitions.sql" >>"$logs/structure-load.log" 2>&1 &&
      record PASS structure "the schema-only dump plus $old_tag's dump_definitions_sql loads into an empty database" ||
      record FAIL structure "loading failed: $(tail -3 "$logs/structure-load.log" | tr '\n' ';')"
    run_bg new-loaded "$port" loaded "$candidate_bin"
    sql "$port" loaded <<'EOF' >/dev/null 2>&1 || true
insert into customers select g, 'c'||g, case when g % 3 = 0 then null else 'r'||(g % 3) end from generate_series(1,50) g;
insert into orders select g, 1 + g % 50, g, 'n' from generate_series(1,500) g;
insert into ledger select g, g, g % 7 from generate_series(1,100) g;
insert into events select g, g % 20, 1 from generate_series(1,300) g;
EOF
    load_live="orders_copy chain1 orders_wide cust_totals cust_join cust_join_left tenant_totals tenant_join ord_paused ledger_ovf"
    WAIT=240 wait_all "$port" loaded "$candidate_bin" live $load_live || true
    bad=$(missing_status "$port" loaded "$candidate_bin" live $load_live)
    [ -z "$bad" ] && record PASS structure "every loaded definition built and is live (including both JOIN aggregates and the one the dump held paused)" ||
      record FAIL structure "not live after the load:$bad"
    p3=$(status_lines "$port" loaded "$candidate_bin" | { grep -E '=paused$' || true; } | sed 's/=.*//' | sort | tr '\n' ' ')
    # shellcheck disable=SC2086
    [ "$p3" = "$(sorted_words $shapes_grammar_paused)" ] &&
      record PASS structure "paused: only the definitions the candidate refuses (${p3:-none})" ||
      record FAIL structure "paused after the load: [$p3]"
    check_self "$port" loaded structure orders_copy chain1 cust_totals cust_join cust_join_left tenant_totals tenant_join
    stop_run new-loaded
  fi
else
  record SKIP structure "not selected"
fi

if want pgrestore; then
  say "5b. pg_dump and pg_restore"
  sql "$port" postgres -c "create database restored"
  if "$pg_bin/pg_restore" -h 127.0.0.1 -p "$port" -U postgres -d restored --no-owner "$work/shapes.dump" >"$logs/pg_restore.log" 2>&1; then
    record PASS pgrestore "pg_restore of the $old_tag database loads ($(grep -c . "$logs/pg_restore.log") log lines)"
  else
    record INFO pgrestore "pg_restore reported errors (often harmless, e.g. CREATE SCHEMA public): $(head -c 200 "$logs/pg_restore.log" | tr '\n' ';')"
  fi
  run_bg new-restored "$port" restored "$candidate_bin"
  restored_set="orders_copy chain1 orders_wide cust_totals cust_join cust_join_left tenant_totals tenant_join ord_paused ledger_ovf"
  WAIT=60 wait_all "$port" restored "$candidate_bin" paused $restored_set || true
  not_paused=$(missing_status "$port" restored "$candidate_bin" paused $restored_set)
  # The documented reason, on each one that was not already paused before the dump.
  wrong_reason=""
  for n in $restored_set; do
    [ "$n" != ord_paused ] || continue
    grep -q 'restored from a logical dump' <<<"$(failure_reason "$port" restored "$n")" || wrong_reason="$wrong_reason $n"
  done
  if [ -z "$not_paused" ] && [ -z "$wrong_reason" ]; then
    reason=$(failure_reason "$port" restored orders_copy)
    record PASS pgrestore "every definition paused on the restored database, as documented; orders_copy: $(echo "$reason" | cut -c1-120)"
  elif [ -z "$not_paused" ]; then
    record FAIL pgrestore "paused, but not for the documented logical-restore reason:$wrong_reason"
  else
    record FAIL pgrestore "documented pause after a logical restore did not happen for:$not_paused"
  fi
  for n in $restored_set; do trellis "$port" restored "$candidate_bin" apply "RESUME TRANSFORM $n" >>"$logs/pgrestore-resume.log" 2>&1 || true; done
  WAIT=240 wait_all "$port" restored "$candidate_bin" live $restored_set || true
  bad=$(missing_status "$port" restored "$candidate_bin" live $restored_set)
  [ -z "$bad" ] && record PASS pgrestore "after RESUME every definition is live again" || record FAIL pgrestore "not live after RESUME:$bad"
  check_self "$port" restored pgrestore orders_copy chain1 cust_totals cust_join cust_join_left tenant_totals tenant_join
  stop_run new-restored
else
  record SKIP pgrestore "not selected"
fi

if want basebackup; then
  say "5c. pg_basebackup restore"
  mv "$work/backup" "$work/cluster-b-data" 2>/dev/null || true
  mkdir -p "$work/cluster-b"
  rm -rf "$work/cluster-b/data"; mv "$work/cluster-b-data" "$work/cluster-b/data"; chmod 700 "$work/cluster-b/data"
  if start_cluster "$work/cluster-b" "$port_b"; then
    run_bg new-backup "$port_b" shapes "$candidate_bin"
    # The stored statuses read live before the claim (the old build wrote
    # them), and the candidate's calls refuse until it owns the instance.
    wait_for 120 "the candidate's claim" owner_is "$port_b" shapes "$cand_ver" ||
      record FAIL basebackup "the candidate did not claim the restored cluster within 120 s"
    WAIT=240 wait_all "$port_b" shapes "$candidate_bin" live $shapes_expected_live || true
    bad=$(missing_status "$port_b" shapes "$candidate_bin" live $shapes_expected_live)
    [ -z "$bad" ] && record PASS basebackup "the restored cluster opens under the candidate and every expected definition is live (no pause, no RESUME)" ||
      record FAIL basebackup "not live on the restored cluster:$bad"
    p5=$(status_lines "$port_b" shapes "$candidate_bin" | { grep -E '=paused$' || true; } | sed 's/=.*//' | sort | tr '\n' ' ')
    # shellcheck disable=SC2086
    [ "$p5" = "$(sorted_words $shapes_paused)" ] &&
      record PASS basebackup "paused: only the expected set ($p5)" || record FAIL basebackup "paused on the restored cluster: [$p5]"
    check_self "$port_b" shapes basebackup orders_copy chain1 orders_wide cust_totals cust_join cust_join_left tenant_totals tenant_join nan_totals nan_join
    stop_run new-backup
  else
    record FAIL basebackup "the base backup did not start as a cluster (see $logs/pg-$port_b.log)"
  fi
else
  record SKIP basebackup "not selected"
fi

if want clients; then
  record MANUAL clients "Ruby gem and Elixir package: not automated; run the runbook's commands (docs/releasing.md, The upgrade battery, step 6) against $(url "$port" clients), with --keep"
else
  record SKIP clients "not selected"
fi

# mixed_trellis_run: the candidate's `trellis run` started beside a live old
# instance. From a release before the claim (ADR-0023 rule 11) it raises the
# catalog floor, the old instance stands by below it and stays up, and once
# the old registry rows age out and its drains end the candidate migrates and
# claims. The writes made across the yield converge. The step expects the
# candidate's migrations to raise the floor above the old release (from 0.4.0
# that is the only floor raise): a candidate whose migrations leave it fails
# the floor checks here and in mixed_embedded.
mixed_trellis_run() {
  local t0 secs floor out
  sql "$port" mixed -c "create table m(id bigint primary key, g bigint not null)" -c "create index on m(g)" -c "insert into m select g, g % 5 from generate_series(1,200) g"
  apply_old mixed 'TRANSFORM m_agg FROM m GROUP BY g SELECT g AS g, COUNT(*) AS n'
  audit_install "$port" mixed
  run_old_bg old-mixed "$port" mixed
  WAIT=120 wait_all "$port" mixed "$old_bin" live m_agg || true
  sql "$port" mixed -c "insert into m select g, g % 5 from generate_series(201,300) g"
  sleep 3
  pre_mixed_history=$(history "$port" mixed)
  t0=$SECONDS
  run_bg new-mixed "$port" mixed "$candidate_bin"
  sql "$port" mixed -c "insert into m select g, g % 5 from generate_series(301,400) g"
  if wait_for 30 "the raised floor" floor_raised "$port" mixed; then
    floor=$(catalog_floor "$port" mixed)
    if wait_for 30 "$old_tag status to name the floor" old_sees_floor "$port" mixed "$floor"; then
      record PASS mixed "the candidate's trellis run raised the catalog floor to $floor; $old_tag's status names it (its process logs nothing to stderr; the audit shows it stands by)"
    else
      record FAIL mixed "$old_tag's status does not name the floor $floor: $(trellis "$port" mixed "$old_bin" status 2>&1 | head -c 300 | tr '\n' ' ')"
    fi
  else
    record FAIL mixed "the candidate's trellis run did not raise the catalog floor above $old_rel within 30 s (floor $(catalog_floor "$port" mixed))"
  fi
  if wait_for 180 "the claim" owner_is "$port" mixed "$cand_ver" && run_alive new-mixed; then
    secs=$((SECONDS - t0))
    if [ "$(history "$port" mixed | wc -l)" -gt "$(wc -l <<<"$pre_mixed_history")" ]; then
      record PASS mixed "the candidate migrated and claimed ${secs}s after it started, once the yield ended"
    else
      record FAIL mixed "the candidate claimed but ran no migration"
    fi
    reg=$(scalar "$port" mixed "select count(*) from trellis.worker_registry where version = '$cand_ver' and last_seen > now() - interval '30 seconds'")
    [ "$reg" -ge 1 ] &&
      record PASS mixed "the candidate's live worker_registry row carries version $cand_ver" ||
      record FAIL mixed "no live worker_registry row carries version $cand_ver"
  else
    record FAIL mixed "the candidate did not claim within 180 s (owner $(scalar "$port" mixed "select attached_version from trellis.trellis_instance"), process $(run_alive new-mixed && echo running || echo exited), log: $(tail -c 300 "$logs/run-new-mixed.log" | tr '\n' ' '))"
  fi
  run_alive old-mixed && record PASS mixed "$old_tag stays up, standing by" || record FAIL mixed "$old_tag exited: $(tail -c 240 "$logs/run-old-mixed.log" | tr '\n' ' ')"
  if out=$(trellis "$port" mixed "$old_bin" apply 'PAUSE TRANSFORM m_agg' 2>&1); then
    record FAIL mixed "$old_tag apply changed the catalog after the claim"
  else
    grep -q "the catalog floor is" <<<"$out" && record PASS mixed "$old_tag apply refuses, naming the floor" ||
      record FAIL mixed "$old_tag apply failed without the floor error: ${out:0:240}"
  fi
  sql "$port" mixed -c "insert into m select g, g % 5 from generate_series(401,600) g" -c "update m set g = g + 1 where id % 7 = 0"
  WAIT=120 wait_all "$port" mixed "$candidate_bin" live m_agg || true
  wait_for 60 "m_agg to equal m" m_agg_exact mixed || true
  m_agg_exact mixed && record PASS mixed "m_agg equals a recompute from m" || record FAIL mixed "m_agg differs from a recompute from m"
  check_self "$port" mixed mixed m_agg
  audit_record "$port" mixed "trellis run beside $old_tag" old-mixed
  stop_run new-mixed; stop_run old-mixed
}
cand_worker_live() { [ "$(scalar "$1" "$2" "select count(*) from trellis.worker_registry where version = '$cand_ver' and not standby and last_seen > now() - interval '30 seconds'" 2>/dev/null || echo 0)" -ge 1 ]; } # port db
old_sees_floor() { trellis "$1" "$2" "$old_bin" status 2>&1 | grep -q "the catalog floor is $3"; } # port db floor
old_page_held() { [ "$(scalar "$1" "$2" "select count(*) from pg_stat_activity where usename = 'trellis_old' and wait_event = 'PgSleep'")" -ge 1 ]; } # port db
m_agg_exact() { # db: m_agg equals a recompute from m
  [ "$(scalar "$port" "$1" "select count(*) from ((select g, count(*)::bigint from m group by g except select g, n from m_agg) union all (select g, n from m_agg except select g, count(*)::bigint from m group by g)) d")" = 0 ]
}

# mixed_embedded: the same with no migrate step anywhere (ADR-0023 rule 3): an
# embedded application's worker (the library probe's `worker`) claims by itself.
mixed_embedded() {
  local t0 secs att
  sql "$port" mixedemb -c "create table m(id bigint primary key, g bigint not null)" -c "create index on m(g)" -c "insert into m select g, g % 5 from generate_series(1,200) g"
  apply_old mixedemb 'TRANSFORM m_agg FROM m GROUP BY g SELECT g AS g, COUNT(*) AS n'
  audit_install "$port" mixedemb
  run_old_bg old-mixedemb "$port" mixedemb
  WAIT=120 wait_all "$port" mixedemb "$old_bin" live m_agg || true
  sql "$port" mixedemb -c "insert into m select g, g % 5 from generate_series(201,300) g"
  sleep 3
  t0=$SECONDS
  worker_bg new-mixedemb "$port" mixedemb "$probe_new" m_agg
  sql "$port" mixedemb -c "insert into m select g, g % 5 from generate_series(301,400) g"
  if wait_for 30 "the raised floor" floor_raised "$port" mixedemb &&
     wait_for 30 "$old_tag status to name the floor" old_sees_floor "$port" mixedemb "$(catalog_floor "$port" mixedemb)"; then
    record PASS mixed "an embedded candidate worker raised the catalog floor to $(catalog_floor "$port" mixedemb); $old_tag's status names it"
  else
    record FAIL mixed "embedded: the floor is $(catalog_floor "$port" mixedemb) and $old_tag's status does not name it: $(trellis "$port" mixedemb "$old_bin" status 2>&1 | head -c 300 | tr '\n' ' ')"
  fi
  if wait_for 180 "the claim" owner_is "$port" mixedemb "$cand_ver" && run_alive new-mixedemb &&
     wait_for 30 "a live candidate worker" cand_worker_live "$port" mixedemb; then
    secs=$((SECONDS - t0))
    record PASS mixed "the embedded candidate worker, with no migrate step, migrated and claimed ${secs}s after it started (its live worker_registry row carries version $cand_ver)"
    att=$(scalar "$port" mixedemb "select coalesce(attached_version, 'none') from trellis.trellis_instance")
    [ "$att" = "$cand_ver" ] &&
      record PASS mixed "the embedded candidate recorded the takeover work as version $cand_ver's" ||
      record FAIL mixed "after the embedded candidate took over, trellis_instance.attached_version is $att, not $cand_ver"
  else
    record FAIL mixed "the embedded candidate worker did not claim within 180 s (process $(run_alive new-mixedemb && echo running || echo exited), log: $(tail -c 300 "$logs/run-new-mixedemb.log" | tr '\n' ' '))"
  fi
  sql "$port" mixedemb -c "insert into m select g, g % 5 from generate_series(401,600) g"
  WAIT=120 wait_all "$port" mixedemb "$candidate_bin" live m_agg || true
  wait_for 60 "m_agg to equal m" m_agg_exact mixedemb || true
  m_agg_exact mixedemb && record PASS mixed "embedded: m_agg equals a recompute from m" || record FAIL mixed "embedded: m_agg differs from a recompute from m"
  check_self "$port" mixedemb mixed m_agg
  audit_record "$port" mixedemb "embedded worker beside $old_tag" old-mixedemb
  stop_run new-mixedemb; stop_run old-mixedemb
}

# mixed_paged: a deploy whose migrate step is followed by a define, while an
# old drain pages through a share of five times drain_batch_cap (100,000
# records), each old page held 10 s so the share is in
# flight across the yield (#2337). The takeover waits for it to end, so
# `migrate` may run out of its budget (T0256) and be run again.
mixed_paged() {
  local db=mixedpage runs claimed drain chunk before across xids
  sql "$port" "$db" -c "create table p(id bigint primary key, g bigint not null, v bigint not null)" -c "create index on p(g)" -c "insert into p select g, g % 7, g from generate_series(1,1000) g"
  apply_old "$db" 'TRANSFORM p_copy FROM p SELECT v AS v'
  audit_install "$port" "$db"
  run_old_bg old-page "$port" "$db"
  WAIT=120 wait_all "$port" "$db" "$old_bin" live p_copy || true
  sql "$port" "$db" -c "create trigger aa_battery_slow after insert or update or delete on public.p_copy for each statement execute function audit.slow(10)"
  sql "$port" "$db" -c "insert into p select g, g % 7, g from generate_series(1001, 501000) g"
  seed_rows=$((seed_rows + 501000))
  if ! wait_for 180 "an old drain page in flight" old_page_held "$port" "$db"; then
    record FAIL mixed "paged: no $old_tag drain of the 500,000-row share was in flight, so the case did not run"
    stop_run old-page; return 0
  fi
  if runs=$(migrate_new "$port" "$db"); then
    record PASS mixed "paged: the candidate's migrate claimed with an old paged drain in flight, in $runs run(s)$([ "$runs" -gt 1 ] && echo ", the first ones out of budget (T0256), as documented")"
  else
    record FAIL mixed "paged: the candidate's migrate failed after $runs run(s): $(tail -c 300 "$logs/migrate-$db.log" | tr '\n' ' ')"
    stop_run old-page; return 0
  fi
  if trellis "$port" "$db" "$candidate_bin" apply 'TRANSFORM p_tot FROM p GROUP BY g SELECT g AS g, COUNT(*) AS n, SUM(v) AS s' >>"$logs/apply-page.log" 2>&1; then
    record PASS mixed "paged: a define in the same deploy, right after migrate, is accepted"
  else
    record FAIL mixed "paged: the define after migrate refused: $(tail -c 300 "$logs/apply-page.log" | tr '\n' ' ')"
  fi
  run_bg new-page "$port" "$db" "$candidate_bin"
  WAIT=300 wait_all "$port" "$db" "$candidate_bin" live p_copy p_tot || true
  read -r claimed drain chunk before across <<<"$(audit_after_claim "$port" "$db" p_copy)"
  xids=$(scalar "$port" "$db" "select count(distinct xid) from audit.w where usr = 'trellis_old' and tbl = 'public.p_copy' and app is distinct from 'trellis build chunk'")
  if [ "$(ver_cmp "$old_rel" 0.4.0)" -ge 0 ]; then
    # A release with the claim (ADR-0023 rule 11 is for those before it) is
    # fenced (rule 8), not told to yield: the claim takes the handover lock
    # exclusive, which waits for the in-flight page, and raises the floor in
    # that same hold, so the floor-to-claim window is empty. The audit below
    # is the check.
    if [ "$xids" -ge 1 ]; then
      record PASS mixed "paged: $old_tag's in-flight drain page ($xids transactions on p_copy) ended before the claim"
    else
      record FAIL mixed "paged: precondition: $old_tag wrote nothing on p_copy before the claim"
    fi
  elif [ "${across:-0}" -ge 1 ] && [ "$xids" -ge 3 ]; then
    record PASS mixed "paged: $old_tag paged the share ($xids transactions on p_copy), $across of them committed after the floor was raised and before the claim"
  else
    record FAIL mixed "paged: precondition: $old_tag's drain was not paged across the yield ($xids transactions on p_copy, $across between the floor and the claim)"
  fi
  sql "$port" "$db" -c "drop trigger aa_battery_slow on public.p_copy" -c "update p set v = v + 1 where id % 1000 = 0"
  wait_for 120 "p_copy and p_tot to equal p" p_exact "$db" || true
  p_exact "$db" && record PASS mixed "paged: p_copy and p_tot equal a recompute from p" ||
    record FAIL mixed "paged: p_copy or p_tot differs from a recompute from p"
  check_self "$port" "$db" mixed p_copy p_tot
  audit_record "$port" "$db" "paged drain across the yield" old-page
  stop_run new-page; stop_run old-page
}
p_exact() { # db
  [ "$(scalar "$port" "$1" "select (select count(*) from ((select id, v from p except select id, v from p_copy) union all (select id, v from p_copy except select id, v from p)) d)
     + (select count(*) from ((select g, count(*)::bigint, sum(v) from p group by g except select g, n, s from p_tot) union all (select g, n, s from p_tot except select g, count(*)::bigint, sum(v) from p group by g)) d)")" = 0 ]
}

if want mixed; then
  say "7. the candidate takes over from a live $old_tag instance"
  if [ "$(ver_cmp "$old_rel" 0.2.0)" -lt 0 ]; then
    record INFO mixed "not run: $old_tag predates the catalog floor, so it can't stand by below the floor the takeover raises"
  else
    mixed_trellis_run
    if [ -z "$probe_new" ]; then
      record FAIL mixed "the probe does not build against the candidate, so the embedded takeover did not run (see $logs/build-probe-candidate.log)"
    else
      mixed_embedded
    fi
    mixed_paged
  fi
else
  record SKIP mixed "not selected"
fi

# manifest_ids <manifest> <release>: the identity of each line of a
# feature-floor manifest whose release is after <release> (check-floors.py's:
# the line without its release, and an admission without its case).
manifest_ids() {
  local line rel id
  while IFS= read -r line; do
    case "$line" in ''|'#'*) continue ;; esac
    rel=${line##* }; id=${line% *}
    case "$id" in "admit "*) id=${id%% by *} ;; esac
    [ "$(ver_cmp "$rel" "$2")" -le 0 ] || echo "$id"
  done <"$1"
}
not_alive() { ! run_alive "$1"; }
# leftovers <port> <db> <id> <name>: its transform_definitions row, the rows
# any trellis table keeps for that id (by transform_id or definition_id), its
# hidden tables (agg_<id>, join_<id>_*, join1_<id>_*) and its target's ledger.
leftovers() {
  scalar "$1" "$2" "select coalesce(sum((xpath('/row/c/text()', query_to_xml(format('select count(*) c from trellis.%I where %I = %s', c.relname, a.attname, $3), false, true, '')))[1]::text::bigint), 0)
      + (select count(*) from trellis.transform_definitions where id = $3)
      + (select count(*) from pg_class where relnamespace = 'trellis'::regnamespace and relname ~ ('^(agg|join|join1)_' || $3 || '(_|\$)'))
      + (to_regclass('public.$4__ledger') is not null)::int
    from pg_class c join pg_attribute a on a.attrelid = c.oid
   where c.relnamespace = 'trellis'::regnamespace and c.relkind in ('r', 'p')
     and a.attname in ('transform_id', 'definition_id') and not a.attisdropped"
}

# A release before 0.2.0 carries no floor check (ADR-0024 rule 8). It refuses
# the database in `migrate`, which its `run` and `apply` both call first
# (pre_floor_refusal).
rollback_before_floors() {
  local out first
  run_bg down-shapes "$port" shapes "$old_bin"
  if wait_for 60 "$old_tag to exit" not_alive down-shapes; then
    first=$(grep -m1 -iE "$pre_floor_refusal" "$logs/run-down-shapes.log" || true)
    if [ -n "$first" ]; then
      record PASS downgrade "$old_tag run refuses the database the candidate migrated: ${first:0:240}"
    else
      record FAIL downgrade "$old_tag run exited without the migration refusal: $(head -c 240 "$logs/run-down-shapes.log")"
    fi
  else
    record FAIL downgrade "$old_tag run is up on a database the candidate migrated: $(status_lines "$port" shapes "$old_bin" | tr '\n' ' ')"
    stop_run down-shapes
  fi
  if out=$(trellis "$port" shapes "$old_bin" apply 'TRANSFORM rb_probe FROM orders SELECT amount AS amount' 2>&1); then
    record FAIL downgrade "$old_tag apply defined a transform on a database the candidate migrated"
  elif first=$(grep -m1 -iE "$pre_floor_refusal" <<<"$out"); then
    record PASS downgrade "$old_tag apply refuses it too: ${first:0:240}"
  else
    record FAIL downgrade "$old_tag apply failed without the migration refusal: ${out:0:240}"
  fi
  record INFO downgrade "rolling back to $old_tag means restoring a backup taken before the upgrade, which discards the application's writes since: $old_tag carries no floors (ADR-0024 rule 8, docs/upgrading.md); the release notes say so"
}

# cand_define_all <db> <label>: on a new database of the shapes schema, the
# candidate defines every shape and one definition per candidate-only feature
# (rollback_new_defs), runs as `trellis run` (process cand-<db>) and has them
# all live. Sets shared (the shapes) and cand_only (the candidate-only names),
# and cand_text[name] to each candidate-only definition.
declare -A cand_text=()
cand_define_all() {
  local db=$1 label=$2 e rest name text
  shared="orders_copy chain1 orders_wide cust_totals cust_join cust_join_left tenant_totals tenant_join"
  cand_only=""
  sql "$port" postgres -c "create database $db"
  sql "$port" "$db" <<<"$shapes_schema"
  seed_rows=$((seed_rows + 3180))
  apply_new() { trellis "$port" "$db" "$candidate_bin" apply "$1" >>"$logs/apply-$db.log" 2>&1 </dev/null || { record FAIL "$label" "the candidate refused: $1"; return 1; }; }
  apply_new 'TRANSFORM orders_copy FROM orders SELECT amount AS amount, amount + 1 AS plus' || return 1
  apply_new 'TRANSFORM cust_totals FROM orders GROUP BY customer_id SELECT customer_id AS customer_id, COUNT(*) AS n, SUM(amount) AS total' || return 1
  apply_new 'TRANSFORM cust_join FROM orders JOIN customers ON orders.customer_id = customers.id GROUP BY customers.region SELECT customers.region AS region, COUNT(*) AS n, SUM(orders.amount) AS total' || return 1
  apply_new 'TRANSFORM cust_join_left FROM orders LEFT JOIN customers ON orders.customer_id = customers.id GROUP BY customers.region SELECT customers.region AS region, COUNT(*) AS n' || return 1
  apply_new 'TRANSFORM tenant_totals FROM events GROUP BY tenant SELECT tenant AS tenant, COUNT(*) AS n, SUM(v) AS s' || return 1
  apply_new 'TRANSFORM tenant_join FROM events JOIN customers ON events.tenant = customers.id GROUP BY events.tenant SELECT events.tenant AS tenant, COUNT(*) AS n' || return 1
  apply_new 'TRANSFORM orders_wide FROM orders SELECT amount AS amount, amount + 2 AS plus2, amount + 3 AS plus3' || return 1
  while IFS= read -r e; do
    rest=${e#*|}; name=${rest%%|*}; text=${rest#*|}
    apply_new "$text" || return 1
    cand_only="$cand_only $name"
    cand_text[$name]=$text
  done < <(active_rollback_defs)
  run_bg "cand-$db" "$port" "$db" "$candidate_bin"
  WAIT=240 wait_all "$port" "$db" "$candidate_bin" live orders_copy || { record FAIL "$label" "orders_copy did not go live under the candidate"; return 1; }
  apply_new 'TRANSFORM chain1 FROM orders_copy SELECT plus AS plus_again' || return 1
  # shellcheck disable=SC2086
  if ! WAIT=240 wait_all "$port" "$db" "$candidate_bin" live $shared $cand_only; then
    record FAIL "$label" "under the candidate, not live:$(missing_status "$port" "$db" "$candidate_bin" live $shared $cand_only)"
    return 1
  fi
}

# From 0.2.0 on: the candidate defines every shape and the candidate-only
# definitions, with writes; the old release then runs on that database.
rollback_with_floors() {
  local db=rollback n e floor id out first missing covered stmt
  # Every manifest line after the old release is covered by a definition.
  if [ -f "$cand_src/.github/feature-floors.txt" ]; then
    covered=$(active_rollback_defs | while IFS= read -r e; do echo "${e%%|*}" | tr ';' '\n'; done)
    missing=$(manifest_ids "$cand_src/.github/feature-floors.txt" "$old_rel" | grep -vxF -f <(echo "${covered:-<none>}") || true)
    if [ -n "$missing" ]; then
      record FAIL downgrade "candidate-only features no rollback definition uses (add each to rollback_new_defs): $(echo "$missing" | head -5 | tr '\n' ';')"
    else
      record PASS downgrade "every feature after $old_rel in the candidate's feature-floor manifest has a rollback definition"
    fi
  else
    record FAIL downgrade "the candidate has no .github/feature-floors.txt"
  fi
  cand_define_all "$db" downgrade || return 0
  start_writers "$port" "$db"
  sleep 5
  for n in $cand_only; do
    floor=$(scalar "$port" "$db" "select floor_version from trellis.transform_definitions where target_table = 'public.$n'")
    if [ "$(ver_cmp "$floor" "$old_rel")" -gt 0 ]; then
      record PASS downgrade "$n has floor $floor under the candidate, after $old_rel"
    else
      record FAIL downgrade "$n has floor $floor, which $old_tag meets: its rollback_new_defs entry uses no candidate-only feature"
    fi
  done
  floor=$(scalar "$port" "$db" "select version from trellis.catalog_floor")
  stop_run "cand-$db"

  if [ "$(ver_cmp "$floor" "$old_rel")" -gt 0 ]; then
    # The candidate raised the catalog floor: every handle of the old release
    # refuses with the floor error (ADR-0024 rule 2); `run` stands by.
    run_bg old-rb "$port" "$db" "$old_bin"
    sleep 15
    if run_alive old-rb && grep -q "the catalog floor is $floor" "$logs/run-old-rb.log"; then
      record PASS downgrade "$old_tag run stands by below the catalog floor $floor, naming it"
    else
      record FAIL downgrade "$old_tag run below the catalog floor $floor: $(head -c 240 "$logs/run-old-rb.log")"
    fi
    stop_run old-rb
    if out=$(trellis "$port" "$db" "$old_bin" apply 'PAUSE TRANSFORM orders_copy' 2>&1); then
      record FAIL downgrade "$old_tag apply changed a catalog above its floor"
    elif grep -q "the catalog floor is $floor" <<<"$out"; then
      record PASS downgrade "$old_tag apply refuses with the floor error"
    else
      record FAIL downgrade "$old_tag apply failed without the floor error: ${out:0:240}"
    fi
    out=$(trellis "$port" "$db" "$old_bin" status 2>&1 || true)
    if grep -q "$floor" <<<"$out"; then
      record PASS downgrade "$old_tag status reads the catalog and names the floor"
    else
      record FAIL downgrade "$old_tag status does not name the catalog floor $floor: ${out:0:240}"
    fi
    stop_writers
    record INFO downgrade "the candidate raised the catalog floor to $floor, above $old_rel: rolling back to $old_tag is the candidate's rollback command (the rollback step)"
    return 0
  fi

  # The old release on the candidate's database, the writers still running.
  run_bg old-rb "$port" "$db" "$old_bin"
  for n in $cand_only; do
    floor=$(scalar "$port" "$db" "select floor_version from trellis.transform_definitions where target_table = 'public.$n'")
    if wait_for 120 "$n paused" paused_with "$port" "$db" "$n" "this release can't run transform [^:]*$n: its floor, the oldest Trellis release that can run it, is $floor, and this binary runs release $old_rel"; then
      record PASS downgrade "$old_tag pauses $n with the documented reason"
    else
      record FAIL downgrade "$old_tag: $n is $(stored_status "$port" "$db" "$n"), reason: $(failure_reason "$port" "$db" "$n" | head -c 200)"
    fi
  done
  # shellcheck disable=SC2086
  WAIT=240 wait_all "$port" "$db" "$old_bin" live $shared || true
  stop_writers
  sleep 5
  # shellcheck disable=SC2086
  missing=$(missing_status "$port" "$db" "$old_bin" live $shared)
  if [ -z "$missing" ]; then
    record PASS downgrade "$old_tag runs every other definition: all live"
    # shellcheck disable=SC2086
    PROBE=$probe_old check_self "$port" "$db" downgrade $shared
  else
    record FAIL downgrade "under $old_tag, not live:$missing"
  fi
  for n in $cand_only; do
    floor=$(scalar "$port" "$db" "select floor_version from trellis.transform_definitions where target_table = 'public.$n'")
    for stmt in "RESUME TRANSFORM $n" "DROP TRANSFORM $n"; do
      if out=$(trellis "$port" "$db" "$old_bin" apply "$stmt" 2>&1); then
        record FAIL downgrade "$old_tag accepted $stmt above its floor"
      elif grep -qE "its floor(, the oldest Trellis release that can run it,)? is $floor" <<<"$out" && [ "$(stored_status "$port" "$db" "$n")" = paused ] &&
        [ -n "$(scalar "$port" "$db" "select to_regclass('public.$n')")" ]; then
        record PASS downgrade "$old_tag refuses $stmt, naming the floor, and changes nothing"
      else
        record FAIL downgrade "$old_tag $stmt: ${out:0:200}"
      fi
    done
  done
  if run_alive old-rb; then record PASS downgrade "$old_tag stayed up throughout"
  else record FAIL downgrade "$old_tag exited: $(tail -c 240 "$logs/run-old-rb.log")"; fi
  stop_run old-rb

  # Roll forward: the paused definitions stay paused until RESUME.
  run_bg cand-rb2 "$port" "$db" "$candidate_bin"
  sleep 15
  # shellcheck disable=SC2086
  WAIT=180 wait_all "$port" "$db" "$candidate_bin" live $shared || true
  for n in $cand_only; do
    if [ "$(stored_status "$port" "$db" "$n")" = paused ]; then
      record PASS downgrade "rolled forward, $n stays paused until RESUME"
    else
      record FAIL downgrade "rolled forward, $n is $(stored_status "$port" "$db" "$n") without a RESUME"
    fi
  done
  # The first candidate-only definition is dropped there, the rest resumed.
  first=""; local resumed=""
  for n in $cand_only; do
    if [ -z "$first" ]; then
      first=$n
      id=$(scalar "$port" "$db" "select id from trellis.transform_definitions where target_table = 'public.$n'")
      if trellis "$port" "$db" "$candidate_bin" apply "DROP TRANSFORM $n" >>"$logs/apply-rollback.log" 2>&1 &&
        [ -z "$(scalar "$port" "$db" "select to_regclass('public.$n')")" ] && [ "$(leftovers "$port" "$db" "$id" "$n")" = 0 ]; then
        record PASS downgrade "rolled forward, DROP TRANSFORM $n removes its target, catalog rows and hidden tables"
      else
        record FAIL downgrade "rolled forward, DROP TRANSFORM $n left state behind (see $logs/apply-rollback.log; leftovers $(leftovers "$port" "$db" "$id" "$n"))"
      fi
    else
      trellis "$port" "$db" "$candidate_bin" apply "RESUME TRANSFORM $n" >>"$logs/apply-rollback.log" 2>&1 || record FAIL downgrade "RESUME TRANSFORM $n refused"
      resumed="$resumed $n"
    fi
  done
  # shellcheck disable=SC2086
  if WAIT=240 wait_all "$port" "$db" "$candidate_bin" live $shared $resumed; then
    record PASS downgrade "rolled forward, every definition converges${resumed:+ (resumed:$resumed)}"
    # shellcheck disable=SC2086
    check_self "$port" "$db" downgrade $shared $resumed
  else
    record FAIL downgrade "rolled forward, not live:$(missing_status "$port" "$db" "$candidate_bin" live $shared $resumed)"
  fi
  [ -n "$cand_only" ] || record INFO downgrade "the candidate adds no feature after $old_rel: $old_tag runs every definition it can define"
  stop_run cand-rb2
}

# ring_takeover: the candidate's `trellis run` takes over a ring the old
# release filled (#2199): the old release stages and seals with no drain
# thread until the ring is full and a backlog sits in the active slot, then
# the candidate starts while a dump-shaped session holds ACCESS SHARE on
# every table (as pg_dump does) and another holds the 1-1 target `q_copy`,
# so the batches with `q` rows can't drain. Writers run throughout. Every
# key is written by the writers alone, so the targets equal a recompute only
# if no ring row was lost or applied twice across the switch.
ring_takeover() {
  local db=ring dump_secs=20 stall_secs=40 t0 secs states full iters dump_pid stall_pid
  sql "$port" "$db" -c "create table r(id bigint primary key, g bigint not null, v bigint not null)" \
    -c "create index on r(g)" -c "create table q(id bigint primary key, v bigint not null)" \
    -c "insert into r select g, g % 11, g from generate_series(1, 2000) g" \
    -c "insert into q select g, g from generate_series(1, 500) g"
  seed_rows=$((seed_rows + 2500))
  apply_old "$db" 'TRANSFORM r_agg FROM r GROUP BY g SELECT g AS g, COUNT(*) AS n, SUM(v) AS s' || { record FAIL ring "$old_tag refused a definition (see $logs/apply-old.log)"; return 0; }
  apply_old "$db" 'TRANSFORM r_copy FROM r SELECT g AS g, v AS v' || { record FAIL ring "$old_tag refused a definition (see $logs/apply-old.log)"; return 0; }
  apply_old "$db" 'TRANSFORM q_copy FROM q SELECT v AS v' || { record FAIL ring "$old_tag refused a definition (see $logs/apply-old.log)"; return 0; }
  run_bg old-ring "$port" "$db" "$old_bin"
  WAIT=180 wait_all "$port" "$db" "$old_bin" live r_agg r_copy q_copy || { record FAIL ring "$old_tag did not bring the definitions live"; stop_run old-ring; return 0; }
  : >"$work/ring-writers.on"; : >"$work/ring-iters.log"
  (
    while [ -e "$work/ring-writers.on" ]; do
      sql "$port" "$db" -c "insert into r select 100000 + (random()*900000)::int, (random()*10)::int, (random()*1000)::int from generate_series(1,20) on conflict do nothing" \
        -c "update r set v = v + 1 where id in (select 1 + (random()*1999)::int from generate_series(1,20))" \
        -c "update r set g = (random()*10)::int where id in (select 1 + (random()*1999)::int from generate_series(1,5))" \
        -c "delete from r where id in (select 100000 + (random()*900000)::int from generate_series(1,10))" \
        -c "insert into q select (random()*2000)::int, (random()*1000)::int from generate_series(1,10) on conflict (id) do update set v = excluded.v" \
        >>"$logs/ring-writers.log" 2>&1 || true
      echo >>"$work/ring-iters.log"
      sleep 0.02
    done
  ) &
  bg_pids+=("$!")
  sleep 3
  # The old release stages and seals, but drains nothing: the ring fills,
  # every slot owned by a registry row (a drained one keeps its slot until
  # its successor drains), so its next seal is RingFull.
  stop_run old-ring
  run_bg old-ring-stage "$port" "$db" "$old_bin" --drain-threads 0
  full=0
  for _ in $(seq 1 60); do
    if [ "$(scalar "$port" "$db" "select count(distinct ring_slot) from trellis.segments")" -ge 4 ]; then full=1; break; fi
    sleep 0.5
  done
  sleep 4
  states=$(scalar "$port" "$db" "select string_agg(seg_seq || ':' || ring_slot || ':' || state || case when fence_snapshot is null then '/unfenced' else '' end, ' ' order by seg_seq) from trellis.segments")
  if [ "$full" -eq 1 ]; then
    record PASS ring "$old_tag filled the ring: $states, $(ring_rows "$port" "$db") ring rows"
  else
    record FAIL ring "precondition: $old_tag did not fill the ring ($states)"
  fi
  # A dump in progress (every table's ACCESS SHARE and a snapshot), and a
  # lock on q_copy that holds every batch with q rows.
  sql "$port" "$db" -c "begin isolation level repeatable read" \
    -c "do \$\$ declare t regclass; begin for t in select c.oid::regclass from pg_class c where c.relkind in ('r','p') and c.relnamespace in ('trellis'::regnamespace, 'public'::regnamespace) and c.relname <> 'q_copy' order by c.oid loop execute format('lock table %s in access share mode', t); end loop; end \$\$" \
    -c "select pg_sleep($dump_secs)" -c "commit" >>"$logs/ring-dump.log" 2>&1 &
  dump_pid=$!; bg_pids+=("$dump_pid")
  sql "$port" "$db" -c "begin" -c "lock table public.q_copy in access exclusive mode" \
    -c "select pg_sleep($stall_secs)" -c "commit" >>"$logs/ring-stall.log" 2>&1 &
  stall_pid=$!; bg_pids+=("$stall_pid")
  sleep 1
  t0=$(date +%s)
  run_bg new-ring "$port" "$db" "$candidate_bin"
  if wait_for 180 "the claim" owner_is "$port" "$db" "$cand_ver" && run_alive new-ring; then
    secs=$(($(date +%s) - t0))
    record PASS ring "the candidate claimed the full ring ${secs}s after it started (the dump held it for up to ${dump_secs}s)"
    record INFO ring "slot table at the claim: $(scalar "$port" "$db" "select string_agg(slot || ':' || state || coalesce(':' || rot_xid::text, ''), ' ' order by slot) from trellis.ring_slots")"
  else
    record FAIL ring "the candidate did not claim within 180 s (log: $(tail -c 300 "$logs/run-new-ring.log" | tr '\n' ' '))"
  fi
  wait "$dump_pid" "$stall_pid" || record FAIL ring "the dump or the stall session failed (see $logs/ring-dump.log, $logs/ring-stall.log)"
  sleep 5
  rm -f "$work/ring-writers.on"; sleep 1
  iters=$(wc -l <"$work/ring-iters.log")
  writer_iters_total=$((writer_iters_total + iters * 65 / 80))
  run_alive old-ring-stage && record PASS ring "$old_tag stays up, standing by" || record FAIL ring "$old_tag exited: $(tail -c 240 "$logs/run-old-ring-stage.log" | tr '\n' ' ')"
  WAIT=240 wait_all "$port" "$db" "$candidate_bin" live r_agg r_copy q_copy || record FAIL ring "not live after the stall: $(status_lines "$port" "$db" "$candidate_bin" | tr '\n' ' ')"
  wait_for 240 "the targets to equal a recompute" ring_exact "$db" || true
  if ring_exact "$db"; then
    record PASS ring "r_agg, r_copy and q_copy equal a recompute after $iters writer iterations across the switch"
  else
    record FAIL ring "a target differs from a recompute: $(ring_diff "$db")"
  fi
  check_self "$port" "$db" ring r_agg r_copy q_copy
  wait_for 120 "the ring to drain" ring_drained "$db" || true
  ring_drained "$db" && record PASS ring "the ring drained and retired: $(scalar "$port" "$db" "select string_agg(slot || ':' || state, ' ' order by slot) from trellis.ring_slots")" ||
    record FAIL ring "the ring did not drain: $(scalar "$port" "$db" "select string_agg(seg_seq || ':' || state, ' ' order by seg_seq) from trellis.segments")"
  stop_run new-ring; stop_run old-ring-stage
}
ring_diff() { # db: rows where each target differs from a recompute
  scalar "$port" "$1" "select 'r_agg=' || (select count(*) from ((select g, count(*)::bigint, sum(v) from r group by g except select g, n, s from r_agg) union all (select g, n, s from r_agg except select g, count(*)::bigint, sum(v) from r group by g)) d)
     || ' r_copy=' || (select count(*) from ((select id, g, v from r except select id, g, v from r_copy) union all (select id, g, v from r_copy except select id, g, v from r)) d)
     || ' q_copy=' || (select count(*) from ((select id, v from q except select id, v from q_copy) union all (select id, v from q_copy except select id, v from q)) d)"
}
ring_exact() { [ "$(ring_diff "$1")" = "r_agg=0 r_copy=0 q_copy=0" ]; } # db
ring_drained() { [ "$(scalar "$port" "$1" "select count(*) from trellis.segments where state <> 'drained' and state <> 'active'")" = 0 ]; } # db

if want ring; then
  say "7b. the candidate takes over a full ring $old_tag wrote"
  if [ "$(ver_cmp "$old_rel" 0.4.0)" -lt 0 ]; then
    record INFO ring "not run: written for a one-batch-per-slot ring from 0.4.x"
  else
    ring_takeover
  fi
else
  record SKIP ring "not selected"
fi

if want downgrade; then
  say "8. rollback: $old_tag against a database the candidate wrote"
  stop_run new-shapes; stop_run new-inflight
  sleep 1
  if [ "$(ver_cmp "$old_rel" 0.2.0)" -lt 0 ]; then
    rollback_before_floors
  else
    rollback_with_floors
  fi
else
  record SKIP downgrade "not selected"
fi

# shapes_exact <db>: cust_totals and orders_copy equal a recompute from orders.
shapes_exact() {
  [ "$(scalar "$port" "$1" "select (select count(*) from ((select customer_id, count(*)::bigint, sum(amount) from orders group by 1 except select customer_id, n, total from cust_totals) union all (select customer_id, n, total from cust_totals except select customer_id, count(*)::bigint, sum(amount) from orders group by 1)) d)
     + (select count(*) from ((select id, amount, amount + 1 from orders except select id, amount, plus from orders_copy) union all (select id, amount, plus from orders_copy except select id, amount, amount + 1 from orders)) d)")" = 0 ]
}
target_rows() { local n t=0; for n in "${@:3}"; do t=$((t + $(scalar "$1" "$2" "select count(*) from public.$n"))); done; echo "$t"; } # port db names...
hold_of() { scalar "$1" "$2" "select coalesce(obj_description('trellis'::regnamespace, 'pg_namespace'), '')" 2>/dev/null; } # port db

# Below the catalog floor (docs/upgrading.md): the candidate's `rollback --to`
# the old release, whose `trellis run` (a CLI before 0.4.0 migrates in `run`)
# restores the queue and rebuilds every target, while the hold keeps a
# restarted candidate worker standing by; then forward with the candidate's
# `migrate`. Writers run throughout.
rollback_below_floor() {
  local db=rollbk out above one11 n bad runs
  cand_define_all "$db" rollback || return 0
  start_writers "$port" "$db"
  sleep 5
  stop_run "cand-$db"
  if ! out=$(trellis "$port" "$db" "$candidate_bin" rollback --to "$old_rel" --yes 2>&1); then
    record FAIL rollback "the candidate's rollback --to $old_rel failed: ${out:0:300}"
    stop_writers; return 0
  fi
  echo "$out" >"$logs/rollback-plan.log"
  above=$(sed -n 's/^  public\.\([^ ]*\) (floor [^)]*).*/\1/p' <<<"$out" | sort | tr '\n' ' ')
  one11=$(sed -n 's/^  public\.\([^ ]*\) (floor [^)]*): 1-1.*/\1/p' <<<"$out" | tr '\n' ' ')
  record INFO rollback "the plan lists as above $old_rel: ${above:-none} (1-1, so dropped and defined again forward: ${one11:-none})"
  # shellcheck disable=SC2086
  if [ "$above" = "$(sorted_words $cand_only)" ]; then
    record PASS rollback "the plan names exactly the candidate-only definitions as above $old_rel"
  else
    record FAIL rollback "the plan names [$above] as above $old_rel, expected [$(sorted_words $cand_only)]"
  fi
  # shellcheck disable=SC2086
  n=$(target_rows "$port" "$db" $shared $cand_only)
  if [ "$n" = 0 ] && [[ "$(hold_of "$port" "$db")" == "trellis rollback hold: $cand_ver" ]]; then
    record PASS rollback "rollback emptied every target and left the hold for $cand_ver"
  else
    record FAIL rollback "after rollback: $n target rows, schema comment '$(hold_of "$port" "$db")'"
  fi
  # A candidate worker restarted now stands by under the hold, before and
  # while the old release rebuilds.
  run_bg cand-held "$port" "$db" "$candidate_bin"
  sleep 10
  if run_alive cand-held && grep -q "clear the hold" "$logs/run-cand-held.log" &&
     [ -z "$(scalar "$port" "$db" "select to_regclass('trellis.refinery_schema_history')")" ]; then
    record PASS rollback "a restarted candidate trellis run stands by under the hold and creates nothing ($(grep -m1 'clear the hold' "$logs/run-cand-held.log" | cut -c1-200))"
  else
    record FAIL rollback "a restarted candidate under the hold: process $(run_alive cand-held && echo running || echo exited), log: $(tail -c 300 "$logs/run-cand-held.log" | tr '\n' ' ')"
  fi
  run_bg old-rbk "$port" "$db" "$old_bin"
  # shellcheck disable=SC2086
  if WAIT=300 wait_all "$port" "$db" "$old_bin" live $shared; then
    record PASS rollback "$old_tag restored the queue and rebuilt every definition it meets: $shared"
  else
    record FAIL rollback "under $old_tag, not live:$(missing_status "$port" "$db" "$old_bin" live $shared) (log: $(tail -c 200 "$logs/run-old-rbk.log" | tr '\n' ' '))"
  fi
  bad=""
  for n in $cand_only; do
    [ "$(stored_status "$port" "$db" "$n")" = paused ] && [ "$(target_rows "$port" "$db" "$n")" = 0 ] || bad="$bad $n($(stored_status "$port" "$db" "$n"))"
  done
  [ -z "$bad" ] && record PASS rollback "$old_tag stores each candidate-only definition paused, its target empty" ||
    record FAIL rollback "candidate-only definitions under $old_tag not paused and empty:$bad"
  if run_alive cand-held && ! owner_is "$port" "$db" "$cand_ver" && [ -n "$(hold_of "$port" "$db")" ]; then
    record PASS rollback "the hold kept the candidate standing by while $old_tag ran (owner $(scalar "$port" "$db" "select coalesce(attached_version, 'none') from trellis.trellis_instance"))"
  else
    record FAIL rollback "the hold: candidate $(run_alive cand-held && echo running || echo exited), owner $(scalar "$port" "$db" "select coalesce(attached_version, 'none') from trellis.trellis_instance"), schema comment '$(hold_of "$port" "$db")'"
  fi
  stop_writers
  # shellcheck disable=SC2086
  WAIT=120 wait_all "$port" "$db" "$old_bin" live $shared || true
  wait_for 60 "the rebuilt targets to equal their sources" shapes_exact "$db" || true
  shapes_exact "$db" && record PASS rollback "under $old_tag, cust_totals and orders_copy equal a recompute from orders" ||
    record FAIL rollback "under $old_tag, cust_totals or orders_copy differs from a recompute from orders"
  # shellcheck disable=SC2086
  PROBE=$probe_old check_self "$port" "$db" rollback $shared

  # Forward again: the candidate's migrate takes the instance from the live
  # old release (the transition again), clears the hold, and the candidate
  # worker that stood by takes over.
  start_writers "$port" "$db"
  if runs=$(migrate_new "$port" "$db") && owner_is "$port" "$db" "$cand_ver" && [ -z "$(hold_of "$port" "$db")" ]; then
    record PASS rollback "forward: the candidate's migrate claimed and cleared the hold ($runs run(s))"
  else
    record FAIL rollback "forward: migrate: $(tail -c 300 "$logs/migrate-$db.log" | tr '\n' ' '); owner $(scalar "$port" "$db" "select coalesce(attached_version, 'none') from trellis.trellis_instance"), schema comment '$(hold_of "$port" "$db")'"
  fi
  wait_for 60 "the standing-by candidate to take over" cand_worker_live "$port" "$db" && run_alive cand-held &&
    record PASS rollback "forward: the candidate worker that stood by drains again" ||
    record FAIL rollback "forward: no live candidate worker (log: $(tail -c 200 "$logs/run-cand-held.log" | tr '\n' ' '))"
  for n in $cand_only; do
    if [[ " $one11 " == *" $n "* ]]; then
      { trellis "$port" "$db" "$candidate_bin" apply "DROP TRANSFORM $n" && trellis "$port" "$db" "$candidate_bin" apply "${cand_text[$n]}"; } >>"$logs/apply-$db.log" 2>&1 ||
        record FAIL rollback "forward: dropping and defining $n again failed (see $logs/apply-$db.log)"
    else
      trellis "$port" "$db" "$candidate_bin" apply "RESUME TRANSFORM $n" >>"$logs/apply-$db.log" 2>&1 ||
        record FAIL rollback "forward: RESUME TRANSFORM $n refused (see $logs/apply-$db.log)"
    fi
  done
  sleep 5
  stop_writers
  # shellcheck disable=SC2086
  if WAIT=300 wait_all "$port" "$db" "$candidate_bin" live $shared $cand_only; then
    record PASS rollback "forward: every definition is live again (resumed or defined again: $cand_only)"
  else
    record FAIL rollback "forward: not live:$(missing_status "$port" "$db" "$candidate_bin" live $shared $cand_only)"
  fi
  wait_for 60 "the targets to equal their sources" shapes_exact "$db" || true
  shapes_exact "$db" && record PASS rollback "forward: cust_totals and orders_copy equal a recompute from orders" ||
    record FAIL rollback "forward: cust_totals or orders_copy differs from a recompute from orders"
  # shellcheck disable=SC2086
  check_self "$port" "$db" rollback $shared $cand_only
  stop_run cand-held; stop_run old-rbk
}

if want rollback; then
  say "9. rollback below the catalog floor to $old_tag, then forward"
  stop_run new-shapes; stop_run new-inflight
  if [ "$(ver_cmp "$old_rel" 0.2.0)" -lt 0 ]; then
    record INFO rollback "not run: rolling back to $old_tag, a release before 0.2.0, is restoring a backup (docs/upgrading.md)"
  else
    rollback_below_floor
  fi
else
  record SKIP rollback "not selected"
fi


# ---------------------------------------------------------------- summary
stop_run new-shapes 2>/dev/null || true; stop_run new-inflight 2>/dev/null || true
say "summary"
echo "old:        $old_version ($old_bin)"
echo "candidate:  $cand_version at $cand_rev$cand_dirty ($cand_built)"
echo "postgres:   $("$pg_bin/postgres" --version 2>/dev/null || echo "server_version_num $pg_major")"
est_rows=$((seed_rows + writer_iters_total * 80))
echo "rows written (estimate, for the logbook): $est_rows ($seed_rows seeded, $writer_iters_total writer iterations of about 80)"
npass=0; nfail=0; ninfo=0; nman=0; nskip=0
for r in "${results[@]}"; do
  case "${r%%|*}" in PASS) npass=$((npass+1));; FAIL) nfail=$((nfail+1));; INFO) ninfo=$((ninfo+1));; MANUAL) nman=$((nman+1));; SKIP) nskip=$((nskip+1));; esac
done
echo "PASS=$npass FAIL=$nfail INFO=$ninfo MANUAL=$nman SKIP=$nskip"
if [ "$keep" -eq 1 ]; then
  echo "kept: the cluster on port $port ($work/cluster-a/data; databases shapes, inflight, ctl, mixed, mixedemb, mixedpage, rollback, rollbk, clients, keys, loaded, restored) and, if the basebackup step ran, the clone on port '$port_b' stay running; stop with $pg_bin/pg_ctl -D $work/cluster-a/data stop"
fi
[ "$nfail" -eq 0 ] || exit 1
