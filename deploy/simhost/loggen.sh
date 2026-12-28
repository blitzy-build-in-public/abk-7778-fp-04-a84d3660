#!/usr/bin/env bash
# Deterministic log writer for a simulated Fleetview host.
#
# Feature 6 (log aggregation) is asserted against fixed content, so both logs
# are replayed verbatim from fixtures/log-corpus.ndjson in `seq` order on every
# container start; follow-on lines then start at evt=1001 with messages that
# share no word with the corpus, so `grep -c payment-gateway` stays 6 (4 in
# app.log, 2 in access.log) for the life of the container. Only the seeded
# portion is comparable across runs: follow-on lines carry the current time.
set -euo pipefail

: "${FLEETVIEW_HOST_NAME:?FLEETVIEW_HOST_NAME must name the simulated host}"
readonly HOST_NAME="$FLEETVIEW_HOST_NAME"
# Overridable for a scratch-directory replay; the image uses the defaults.
readonly CORPUS="${CORPUS:-/opt/fleetview/fixtures/log-corpus.ndjson}"
readonly LOG_DIR="${LOG_DIR:-/var/log/fleetview}"
readonly APP_LOG="${LOG_DIR}/app.log"
readonly ACCESS_LOG="${LOG_DIR}/access.log"
readonly FOLLOW_INTERVAL="${SIM_LOG_INTERVAL:-2}"

# The corpus's declared shape; the search and rotation assertions depend on it.
readonly EXPECT_APP_LINES=36 EXPECT_ACCESS_LINES=24
readonly EXPECT_PG_APP=4 EXPECT_PG_ACCESS=2 EXPECT_PG_TOTAL=6

# Three hosts interleave into one `docker compose logs` stream, so this script's
# own output is timestamped and host-tagged; log-file content is never prefixed.
log() { printf '%s [%s] loggen: %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$HOST_NAME" "$*"; }
die() { log "FATAL: $*"; exit 1; }

# Each write is one open-append-close, so rotation cannot strand a line in the
# rotated inode and a signal cannot split one.
counter=1000
trap 'log "signal received, stopping after evt=${counter}"; exit 0' TERM INT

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
  # A restart inside the same container must not inflate the seeded counts.
  if [[ -s $APP_LOG ]]; then log "WARNING: $APP_LOG already has content, skipping corpus replay"; fi
  if [[ -s $ACCESS_LOG ]]; then log "WARNING: $ACCESS_LOG already has content, skipping corpus replay"; fi
else
  [[ -r $CORPUS ]] || die "corpus is not readable: $CORPUS"
  records=0 app=0 access=0 pg_app=0 pg_access=0 last_seq=0
  while IFS= read -r record || [[ -n $record ]]; do
    records=$(( records + 1 ))

    seq=${record#*'"seq":'}
    seq=${seq#"${seq%%[![:space:]]*}"}
    seq=${seq%%,*}
    [[ $seq =~ ^[0-9]+$ ]] || die "record $records: seq '$seq' is not a number"
    (( seq > last_seq )) || die "record $records: seq $seq does not follow $last_seq"
    last_seq=$seq

    src=$(field "$record" source)
    [[ $src == app || $src == access ]] || die "record $records: source '$src' is not app or access"

    # `line` is the last key: strip the prefix through `"line":`, the optional
    # space, the opening quote and the closing `"}`, and keep the text untouched.
    raw=${record#*'"line":'}
    raw=${raw#"${raw%%[![:space:]]*}"}
    raw=${raw%"${raw##*[![:space:]]}"}
    [[ $raw == \"*\"\} ]] || die "record $records: line is not the final quoted key"
    line=${raw#\"}
    line=${line%\"\}}
    [[ -n $line ]] || die "record $records: line is empty"
    [[ $line != *\"* ]] || die "record $records: line holds a quote, parser mis-split"
    [[ $line == *"$src"* ]] || die "record $records: line does not name source $src"

    if [[ $src == app ]]; then
      printf '%s\n' "$line" >> "$APP_LOG"; app=$(( app + 1 ))
      if [[ $line == *payment-gateway* ]]; then pg_app=$(( pg_app + 1 )); fi
    else
      printf '%s\n' "$line" >> "$ACCESS_LOG"; access=$(( access + 1 ))
      if [[ $line == *payment-gateway* ]]; then pg_access=$(( pg_access + 1 )); fi
    fi
  done < "$CORPUS"

  log "seeded app=${app} access=${access} total=$(( app + access ))"

  # Hard gates: a wrong seed would silently invalidate the search assertion.
  [[ $app -eq $EXPECT_APP_LINES ]] || die "app records: expected $EXPECT_APP_LINES, seeded $app"
  [[ $access -eq $EXPECT_ACCESS_LINES ]] || die "access records: expected $EXPECT_ACCESS_LINES, seeded $access"
  app_lines=$(wc -l < "$APP_LOG"); access_lines=$(wc -l < "$ACCESS_LOG")
  [[ $(( app_lines )) -eq $app ]] || die "$APP_LOG: $app_lines lines, expected $app"
  [[ $(( access_lines )) -eq $access ]] || die "$ACCESS_LOG: $access_lines lines, expected $access"
  [[ $pg_app -eq $EXPECT_PG_APP ]] || die "app.log payment-gateway: expected $EXPECT_PG_APP, seeded $pg_app"
  [[ $pg_access -eq $EXPECT_PG_ACCESS ]] || die "access.log payment-gateway: expected $EXPECT_PG_ACCESS, seeded $pg_access"
  [[ $(( pg_app + pg_access )) -eq $EXPECT_PG_TOTAL ]] \
    || die "payment-gateway total: expected $EXPECT_PG_TOTAL, seeded $(( pg_app + pg_access ))"
fi

# Follow-on lines from counter 1001, so the seeded evt range (1..60) stays
# exclusive and the rotation test can tell seeded from live without reading
# timestamps. Level is a pure function of the counter (warn on multiples of 7,
# error on multiples of 11, which wins, else info) and the source alternates
# (app for even counters, access for odd) so both files grow and live tail
# works on either. INVARIANT: no follow-on line may contain payment-gateway or
# any other corpus phrase, because the seeded search count must stay 6 forever.
# A restart inside the container resumes above the highest evt already written.
highest=$(grep -ho 'evt=[0-9]*' "$APP_LOG" "$ACCESS_LOG" | sed 's/evt=//' | sort -n | tail -1 || true)
if [[ -n ${highest:-} ]] && (( 10#$highest > counter )); then counter=$(( 10#$highest )); fi

MESSAGES=("heartbeat tick" "request served" "cache refreshed")
while :; do
  sleep "$FOLLOW_INTERVAL"
  counter=$(( counter + 1 ))
  level=INFO
  if (( counter % 7 == 0 )); then level=WARN; fi
  if (( counter % 11 == 0 )); then level=ERROR; fi     # 11 wins over 7, e.g. evt=1077
  if (( counter % 2 == 0 )); then src=app; target=$APP_LOG; else src=access; target=$ACCESS_LOG; fi
  message=${MESSAGES[$(( counter % 3 ))]}
  printf '%s %s %s evt=%04d %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    "$level" "$src" "$counter" "$message" >> "$target"
done
