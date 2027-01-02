#!/usr/bin/env bash
# Deterministic log writer for a simulated Fleetview host.
#
# Feature 6 (log aggregation) is asserted against fixed content, so both logs
# are seeded from fixtures/log-corpus.ndjson in `seq` order on the first start
# against empty log files. The corpus text is fixed; only each line's leading
# timestamp is rewritten, to a run-relative UTC stamp inside the current UTC
# day (2s apart with seq 60 at seed time, the gap compressed when that block
# would cross midnight), because log_entries is day-partitioned with a 14-day
# retention window and a line stamped in an old day is dropped with its
# partition. The seed is staged in temporary files and renamed into place only
# after every gate passes, so a failed seed leaves both logs empty and is
# replayed on the next start. Follow-on lines start at evt=1001 with messages
# that share no word with the corpus, so `grep -c payment-gateway` stays 6 (4
# in app.log, 2 in access.log) for the life of the container, and each file
# stops growing at SIM_LOG_MAX_BYTES (8 MiB by default) until rotation frees
# space.
set -euo pipefail

: "${FLEETVIEW_HOST_NAME:?FLEETVIEW_HOST_NAME must name the simulated host}"
readonly HOST_NAME="$FLEETVIEW_HOST_NAME"
# Overridable for a scratch-directory replay; the image uses the defaults.
readonly CORPUS="${CORPUS:-/opt/fleetview/fixtures/log-corpus.ndjson}"
readonly LOG_DIR="${LOG_DIR:-/var/log/fleetview}"
readonly APP_LOG="${LOG_DIR}/app.log"
readonly ACCESS_LOG="${LOG_DIR}/access.log"
# Staging paths for the seed: the `.seed.<pid>` suffix keeps them outside the
# `*.log` glob logrotate rotates, and each is renamed into place only after
# every gate below has passed.
readonly APP_SEED="${APP_LOG}.seed.$$"
readonly ACCESS_SEED="${ACCESS_LOG}.seed.$$"
readonly FOLLOW_INTERVAL="${SIM_LOG_INTERVAL:-2}"
# Per-file ceiling on follow-on growth: 8 MiB, so the log files cannot fill the
# disk on their own even where rotation never deletes an old file.
readonly MAX_BYTES="${SIM_LOG_MAX_BYTES:-8388608}"

# The corpus's declared shape; the search and rotation assertions depend on it.
readonly EXPECT_RECORDS=60
readonly EXPECT_APP_LINES=36 EXPECT_ACCESS_LINES=24
readonly EXPECT_PG_APP=4 EXPECT_PG_ACCESS=2 EXPECT_PG_TOTAL=6
# Gap between consecutive seeded timestamps; compressed when 59 gaps would
# reach back past the start of the current UTC day.
readonly SEED_STEP=2

# Three hosts interleave into one `docker compose logs` stream, so this script's
# own output is timestamped and host-tagged; log-file content is never prefixed.
log() { printf '%s [%s] loggen: %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$HOST_NAME" "$*"; }
die() { log "FATAL: $*"; exit 1; }
[[ $MAX_BYTES =~ ^[0-9]+$ ]] \
  || die "SIM_LOG_MAX_BYTES must be a non-negative integer, got '$MAX_BYTES'"
max_bytes=$(( 10#$MAX_BYTES ))

# Each write is one open-append-close, so rotation cannot strand a line in the
# rotated inode and a signal cannot split one.
counter=1000
trap 'log "signal received, stopping after evt=${counter}"; exit 0' TERM INT
# Any exit path drops a staging file that was never renamed: the real logs stay
# empty, so the next start replays the corpus instead of skipping a partial one.
cleanup() { rm -f -- "$APP_SEED" "$ACCESS_SEED"; }
trap cleanup EXIT

mkdir -p "$LOG_DIR"
: >> "$APP_LOG"      # both files exist from the first second, so the agent's
: >> "$ACCESS_LOG"   # tailer can attach before any line is written

# Reads a quoted string field. The corpus is a flat object of quote-free values
# and the image has no JSON tool, so slicing is exact and cannot re-quote.
field() {
  local rest="${1#*\""$2"\":}"
  rest="${rest#"${rest%%[![:space:]]*}"}"
  rest="${rest#\"}"
  printf '%s' "${rest%%\"*}"
}

if [[ -s $APP_LOG ]] || [[ -s $ACCESS_LOG ]]; then
  # A restart inside the same container must not inflate the seeded counts;
  # only a complete seed renames its staging files into place, so content here
  # means the corpus was replayed in full.
  if [[ -s $APP_LOG ]]; then log "WARNING: $APP_LOG already has content, skipping corpus replay"; fi
  if [[ -s $ACCESS_LOG ]]; then log "WARNING: $ACCESS_LOG already has content, skipping corpus replay"; fi
else
  [[ -r $CORPUS ]] || die "corpus is not readable: $CORPUS"
  # Seed into the staging files, never into the real logs: a seed that dies on
  # a gate must leave both logs empty so the next start replays rather than
  # serving a partial corpus. A recycled pid cannot append to a stale leftover.
  : > "$APP_SEED"
  : > "$ACCESS_SEED"
  # log_entries is day-partitioned and the retention worker drops whole day
  # partitions, so a line carrying the corpus's fixed date would land in a
  # dropped or absent partition and never be searchable. The seed reads the
  # current UTC epoch once: seq 60 is stamped at seed time and each earlier
  # record SEED_STEP seconds before it, with the step compressed if the block
  # would otherwise reach back before the start of the current UTC day.
  seed_end=$(date -u +%s)
  [[ $seed_end =~ ^[0-9]+$ ]] || die "current UTC epoch '$seed_end' is not a number"
  day_start=$(( seed_end - seed_end % 86400 ))
  step=$(( (seed_end - day_start) / (EXPECT_RECORDS - 1) ))
  if (( step > SEED_STEP )); then step=$SEED_STEP; fi
  seed_day=$(date -u -d "@$seed_end" +%Y-%m-%d)
  [[ $seed_day =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "cannot derive the UTC seed date: '$seed_day'"
  records=0 app=0 access=0 pg_app=0 pg_access=0 last_seq=0
  while IFS= read -r record || [[ -n $record ]]; do
    records=$(( records + 1 ))

    seq=${record#*'"seq":'}
    seq=${seq#"${seq%%[![:space:]]*}"}
    seq=${seq%%,*}
    [[ $seq =~ ^[0-9]+$ ]] || die "record $records: seq '$seq' is not a number"
    (( seq > last_seq )) || die "record $records: seq $seq does not follow $last_seq"
    last_seq=$seq
    seq_num=$(( 10#$seq ))
    (( seq_num >= 1 && seq_num <= EXPECT_RECORDS )) \
      || die "record $records: seq $seq is outside 1..$EXPECT_RECORDS"

    src=$(field "$record" source)
    [[ $src == app || $src == access ]] || die "record $records: source '$src' is not app or access"

    # `line` is the last key: strip the prefix through `"line":`, the optional
    # space, the opening quote and the closing `"}`, and keep the text byte for
    # byte apart from its leading timestamp, which is rewritten below.
    raw=${record#*'"line":'}
    raw=${raw#"${raw%%[![:space:]]*}"}
    raw=${raw%"${raw##*[![:space:]]}"}
    [[ $raw == \"*\"\} ]] || die "record $records: line is not the final quoted key"
    line=${raw#\"}
    line=${line%\"\}}
    [[ -n $line ]] || die "record $records: line is empty"
    [[ $line != *\"* ]] || die "record $records: line holds a quote, parser mis-split"
    # The backend's log parser takes the leading RFC3339 token as the row
    # timestamp, so that token alone is replaced and the rest of the line stays
    # identical to the corpus.
    stamp_token=${line%% *}
    [[ $line == *" "* ]] || die "record $records: line has no text after its timestamp"
    [[ $stamp_token =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] \
      || die "record $records: leading token '$stamp_token' is not an RFC3339 UTC timestamp"
    stamp_epoch=$(( seed_end - (EXPECT_RECORDS - seq_num) * step ))
    stamp=$(date -u -d "@$stamp_epoch" +%Y-%m-%dT%H:%M:%SZ)
    line="$stamp ${line#* }"
    [[ $line == *"$src"* ]] || die "record $records: line does not name source $src"

    if [[ $src == app ]]; then
      printf '%s\n' "$line" >> "$APP_SEED"; app=$(( app + 1 ))
      if [[ $line == *payment-gateway* ]]; then pg_app=$(( pg_app + 1 )); fi
    else
      printf '%s\n' "$line" >> "$ACCESS_SEED"; access=$(( access + 1 ))
      if [[ $line == *payment-gateway* ]]; then pg_access=$(( pg_access + 1 )); fi
    fi
  done < "$CORPUS"

  # Hard gates, all read from the staging files: a wrong seed would silently
  # invalidate the search assertion.
  [[ $app -eq $EXPECT_APP_LINES ]] || die "app records: expected $EXPECT_APP_LINES, seeded $app"
  [[ $access -eq $EXPECT_ACCESS_LINES ]] || die "access records: expected $EXPECT_ACCESS_LINES, seeded $access"
  app_lines=$(wc -l < "$APP_SEED"); access_lines=$(wc -l < "$ACCESS_SEED")
  [[ $(( app_lines )) -eq $app ]] || die "$APP_SEED: $app_lines lines, expected $app"
  [[ $(( access_lines )) -eq $access ]] || die "$ACCESS_SEED: $access_lines lines, expected $access"
  [[ $pg_app -eq $EXPECT_PG_APP ]] || die "app.log payment-gateway: expected $EXPECT_PG_APP, seeded $pg_app"
  [[ $pg_access -eq $EXPECT_PG_ACCESS ]] || die "access.log payment-gateway: expected $EXPECT_PG_ACCESS, seeded $pg_access"
  [[ $(( pg_app + pg_access )) -eq $EXPECT_PG_TOTAL ]] \
    || die "payment-gateway total: expected $EXPECT_PG_TOTAL, seeded $(( pg_app + pg_access ))"
  # A stamp outside today's UTC date lands outside today's partition, so the
  # seeded line would be dropped with its partition and never searched.
  for seeded in "$APP_SEED" "$ACCESS_SEED"; do
    off_day=$(grep -cv "^${seed_day}T" -- "$seeded" || true)
    [[ $off_day =~ ^[0-9]+$ ]] || die "$seeded: cannot count lines stamped on $seed_day"
    [[ $off_day -eq 0 ]] || die "$seeded: $off_day seeded lines are not stamped on $seed_day"
  done

  # Only with every gate passed do the logs take the seeded content.
  mv -f -- "$APP_SEED" "$APP_LOG"
  mv -f -- "$ACCESS_SEED" "$ACCESS_LOG"
  log "seeded app=${app} access=${access} total=$(( app + access ))"
fi

# Follow-on lines from counter 1001, so the seeded evt range (1..60) stays
# exclusive and the rotation test can tell seeded from live without reading
# timestamps. Level is a pure function of the counter (warn on multiples of 7,
# error on multiples of 11, which wins, else info) and the source alternates
# (app for even counters, access for odd) so both files grow and live tail
# works on either. Each file's growth stops at SIM_LOG_MAX_BYTES until rotation
# frees space, so disk use is bounded without relying on rotated files being
# deleted. INVARIANT: no follow-on line may contain payment-gateway or
# any other corpus phrase, because the seeded search count must stay 6 forever.
# A restart inside the container resumes above the highest evt already written.
highest=$(grep -ho 'evt=[0-9]*' "$APP_LOG" "$ACCESS_LOG" | sed 's/evt=//' | sort -n | tail -1 || true)
if [[ -n ${highest:-} ]] && (( 10#$highest > counter )); then counter=$(( 10#$highest )); fi

MESSAGES=("heartbeat tick" "request served" "cache refreshed")
# Per-file cap state: a file at or past the cap is skipped with a single
# WARNING until rotation removes or empties it, which re-arms the notice.
capped_app=0 capped_access=0
while :; do
  sleep "$FOLLOW_INTERVAL"
  counter=$(( counter + 1 ))
  level=INFO
  if (( counter % 7 == 0 )); then level=WARN; fi
  if (( counter % 11 == 0 )); then level=ERROR; fi     # 11 wins over 7, e.g. evt=1078
  if (( counter % 2 == 0 )); then src=app; target=$APP_LOG; else src=access; target=$ACCESS_LOG; fi
  # The live size is read on every write so a rotated, removed or truncated
  # file resumes at once; the cap pauses growth and never truncates the file
  # or re-seeds it.
  size=$(stat -c %s -- "$target" 2>/dev/null || printf '0')
  [[ $size =~ ^[0-9]+$ ]] || size=0
  if [[ $src == app ]]; then capped=$capped_app; else capped=$capped_access; fi
  if (( size >= max_bytes )); then
    if (( capped == 0 )); then
      log "WARNING: $target is ${size} bytes, at or past SIM_LOG_MAX_BYTES=${MAX_BYTES}; pausing writes to it until rotation frees space"
      if [[ $src == app ]]; then capped_app=1; else capped_access=1; fi
    fi
    continue
  fi
  if [[ $src == app ]]; then capped_app=0; else capped_access=0; fi
  message=${MESSAGES[$(( counter % 3 ))]}
  printf '%s %s %s evt=%04d %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    "$level" "$src" "$counter" "$message" >> "$target"
done
