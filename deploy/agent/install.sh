#!/bin/sh
#
# deploy/agent/install.sh - install, configure or upgrade the Fleetview host
# agent on one Linux host.
#
# What it does, in order:
#   1. creates the `fleetview` system group and user (and adds the user to the
#      `docker` group when that group exists),
#   2. creates the state directory (default /var/lib/fleetview, owned by
#      fleetview, mode 0750) and /etc/fleetview (root:fleetview, mode 0750),
#   3. installs the agent binary as /usr/local/bin/fleetview-agent (mode 0755),
#   4. writes /etc/fleetview/agent.yaml (root:fleetview, mode 0640), either
#      verbatim from --config or rendered from the flags below,
#   5. installs /etc/systemd/system/fleetview-agent.service (mode 0644) unless
#      --no-unit is passed, then reloads systemd, enables the unit and starts or
#      restarts it unless --no-start is passed.
#
# Everything is prompts-free and idempotent: re-running the same command leaves
# the same state, and nothing is asked on stdin.
#
# Exit status is 0 on success, 1 when a precondition on this host is not met
# (not root, no systemd to install the unit with, --upgrade without an existing
# installation, an installed unit that does not come up) and 2 when an option or
# a value for one is refused.
#
# The agent token is never read, written or printed by this script. Write the
# one-time token the dashboard showed for this host into the token file named by
# token_file (default /etc/fleetview/agent.token), mode 0600, before starting
# the agent.
#
# DESTDIR=<dir> stages every written path under <dir> (the standard packaging
# convention): no user or group is created, no ownership is applied (the target
# system's accounts do not exist on the staging host) and systemctl is not
# called. Use it to build a package or to rehearse an install in a scratch
# directory; a real install leaves DESTDIR unset and must run as root.
#
# Examples:
#   # fresh install, rendering the configuration from flags
#   ./install.sh --binary ./fleetview-agent \
#       --backend-url https://fleetview.example.com \
#       --host-id 01ARZ3NDEKTSV4RRFFQ69G5FAV \
#       --token-file /etc/fleetview/agent.token
#
#   # fresh install from a prepared configuration file, installed verbatim
#   ./install.sh --binary ./fleetview-agent --config ./agent.yaml
#
#   # upgrade the binary and unit in place, keeping config, token and state
#   ./install.sh --binary ./fleetview-agent --upgrade
#
#   # install into a container image, where tini supervises the agent instead
#   # of systemd
#   ./install.sh --no-unit --binary ./fleetview-agent --backend-url ... --host-id ...
#
#   # rehearse into a scratch tree
#   DESTDIR=/tmp/stage ./install.sh --binary ./fleetview-agent --backend-url ... --host-id ...

set -eu
umask 027

PROG=$(basename "$0")

usage() {
	cat <<'EOF'
Usage: install.sh [OPTIONS]

Install the Fleetview host agent, its configuration and its systemd unit, or
upgrade an existing installation. Prompts-free and idempotent.

Binary and unit:
  --binary PATH       Agent binary to install (default: ./fleetview-agent when it
                      exists in the current directory, otherwise the
                      fleetview-agent file beside this script - which is where
                      the release tarball keeps it).
  --no-unit           Do not install the systemd unit. Use this on a host without
                      systemd, such as the container image where tini supervises
                      the agent. An already installed unit is left untouched.
  --no-systemd        Synonym for --no-unit.
  --no-start          Install the unit but do not reload systemd, enable it or
                      start/restart it.
  --upgrade           Replace the binary and unit and restart the unit, leaving
                      /etc/fleetview/agent.yaml, the token file and the state
                      directory exactly as they are. Cannot be combined with
                      --config or the configuration flags; edit agent.yaml and
                      re-run without --upgrade to change the configuration.

Configuration - pass either --config or the render flags, never both:
  --config PATH       Install PATH verbatim as /etc/fleetview/agent.yaml. The
                      agent validates it at startup. --config-file PATH is a
                      synonym.
  --backend-url URL   backend_url: absolute http:// or https:// URL of the
                      control plane. Required without --config.
  --host-id ID        host_id: this host's ULID, as issued by the control plane;
                      26 characters of 0-9 and A-Z without I, L, O and U.
                      Required without --config.
  --token-file PATH   token_file (default: /etc/fleetview/agent.token).
  --state-dir PATH    state_dir (default: /var/lib/fleetview). The directory is
                      created, owned by fleetview, mode 0750.
  --report-interval D report_interval as a Go duration between 5s and 300s
                      (default: 30s). A value the agent would refuse at startup
                      is refused here instead.
  --spool-max-bytes N spool_max_bytes between 1048576 (1 MiB) and 1073741824
                      (1 GiB) (default: 67108864, 64 MiB).
  --docker-socket P   docker.socket_path (default: /var/run/docker.sock).
  --registry-allowlist CSV
                      docker.registry_allowlist as a comma-separated list of bare
                      registry hosts (default: docker.io). A registry host takes
                      no scheme, no path and no port.
  --image-allowlist CSV
                      docker.image_allowlist as a comma-separated list of regular
                      expressions (default: empty, any reference an allowed
                      registry serves). A regex that itself contains a comma has
                      to be added to agent.yaml by hand.
  --container-label-filter KV
                      docker.container_label_filter as comma-separated key=value
                      pairs, for example fleetview.host=web-1 (default: empty,
                      the whole Docker daemon). A pair the agent would refuse at
                      startup (no '=', an empty key, or a key containing
                      whitespace) is refused here instead.
  --shell PATH        pty.shell (default: /bin/sh).
  --idle-timeout D    pty.idle_timeout as a Go duration (default: 15m).
  --max-sessions N    pty.max_sessions (default: 2).
  -h, --help          Show this help and exit.

A configuration key whose flag is not given is left out of the rendered file, so
the agent's own default applies; the installer never writes a zero interval or a
zero session cap, which the agent refuses. log_sources, deployment_targets,
service_checks and the acceptance-only synthetic block have no install flag: add
them to /etc/fleetview/agent.yaml by hand, or manage the three lists from the
dashboard once the agent is running.

Environment:
  DESTDIR=<dir>       Stage every written path under <dir>: no user or group is
                      created, no ownership is applied and systemctl is not run.
                      Must be absolute and is removed from paths that stay in the
                      configuration file (state_dir is still /var/lib/fleetview).

Exit status:
  0  the agent is installed (and started, unless --no-start, --no-unit or
     DESTDIR apply)
  1  a precondition on this host is not met: not root, no systemd to install
     the unit with, the unit file missing from the release tarball, --upgrade
     with nothing installed yet, or a unit that did not come up
  2  an option or a value for one is refused
EOF
}

# die reports a failed precondition on this host: the command itself was well
# formed but this host cannot carry it out. Exit 1.
die() {
	printf '%s: error: %s\n' "$PROG" "$*" >&2
	exit 1
}

# usage_error reports an option or a value this installer refuses. Exit 2
# separates a mistyped command, which the operator fixes in the shell, from a
# host that cannot be installed on, so an automation wrapper can tell the two
# apart without parsing the message.
usage_error() {
	printf '%s: error: %s\n' "$PROG" "$*" >&2
	exit 2
}

say() {
	printf '%s: %s\n' "$PROG" "$*"
}

# ---------------------------------------------------------------------------
# Options
# ---------------------------------------------------------------------------

opt_binary=""
opt_config=""
opt_backend_url=""
opt_host_id=""
opt_token_file=""
opt_state_dir=""
opt_report_interval=""
opt_spool_max_bytes=""
opt_docker_socket=""
opt_registry_allowlist=""
opt_image_allowlist=""
opt_container_label_filter=""
opt_shell=""
opt_idle_timeout=""
opt_max_sessions=""
upgrade=0
no_unit=0
no_start=0
render_flags_set=0

# need_value FLAG ARGC VALUE refuses a flag whose value is missing or empty: no
# option of this installer takes an empty value, and treating one as "flag not
# given" would silently keep a default the operator meant to replace.
need_value() {
	[ "$2" -ge 2 ] || usage_error "$1 needs a value (see --help)"
	[ -n "$3" ] || usage_error "$1 needs a non-empty value"
}

while [ $# -gt 0 ]; do
	case "$1" in
	-h | --help)
		usage
		exit 0
		;;
	--binary)
		need_value "$1" $# "${2:-}"
		opt_binary=$2
		shift 2
		;;
	--config | --config-file)
		need_value "$1" $# "${2:-}"
		opt_config=$2
		shift 2
		;;
	--backend-url)
		need_value "$1" $# "${2:-}"
		opt_backend_url=$2
		render_flags_set=1
		shift 2
		;;
	--host-id)
		need_value "$1" $# "${2:-}"
		opt_host_id=$2
		render_flags_set=1
		shift 2
		;;
	--token-file)
		need_value "$1" $# "${2:-}"
		opt_token_file=$2
		render_flags_set=1
		shift 2
		;;
	--state-dir)
		need_value "$1" $# "${2:-}"
		opt_state_dir=$2
		render_flags_set=1
		shift 2
		;;
	--report-interval)
		need_value "$1" $# "${2:-}"
		opt_report_interval=$2
		render_flags_set=1
		shift 2
		;;
	--spool-max-bytes)
		need_value "$1" $# "${2:-}"
		opt_spool_max_bytes=$2
		render_flags_set=1
		shift 2
		;;
	--docker-socket)
		need_value "$1" $# "${2:-}"
		opt_docker_socket=$2
		render_flags_set=1
		shift 2
		;;
	--registry-allowlist)
		need_value "$1" $# "${2:-}"
		opt_registry_allowlist=$2
		render_flags_set=1
		shift 2
		;;
	--image-allowlist)
		need_value "$1" $# "${2:-}"
		opt_image_allowlist=$2
		render_flags_set=1
		shift 2
		;;
	--container-label-filter)
		need_value "$1" $# "${2:-}"
		opt_container_label_filter=$2
		render_flags_set=1
		shift 2
		;;
	--shell)
		need_value "$1" $# "${2:-}"
		opt_shell=$2
		render_flags_set=1
		shift 2
		;;
	--idle-timeout)
		need_value "$1" $# "${2:-}"
		opt_idle_timeout=$2
		render_flags_set=1
		shift 2
		;;
	--max-sessions)
		need_value "$1" $# "${2:-}"
		opt_max_sessions=$2
		render_flags_set=1
		shift 2
		;;
	--upgrade)
		upgrade=1
		shift
		;;
	--no-unit | --no-systemd)
		no_unit=1
		shift
		;;
	--no-start)
		no_start=1
		shift
		;;
	*)
		usage_error "unknown option '$1' (--help lists the options)"
		;;
	esac
done

# ---------------------------------------------------------------------------
# Value validation
#
# Every value that reaches the rendered configuration is checked here so a flag
# cannot forge a YAML key or a new line, and every string is written as a
# double-quoted YAML scalar with backslashes and quotes escaped. Numeric keys
# are written as validated decimal integers and never quoted.
# ---------------------------------------------------------------------------

# deny_unsafe FLAG VALUE rejects a value that could escape a single-line YAML
# scalar or start a YAML indicator if the quoting around it were ever lost.
deny_unsafe() {
	if [ -z "$2" ]; then
		usage_error "$1 needs a non-empty value"
	fi
	if [ "$(printf '%s' "$2" | LC_ALL=C tr -d '\000-\037\177')" != "$2" ]; then
		usage_error "$1 must be a single line: tabs, carriage returns and newlines are refused"
	fi
	case "$2" in
	' '*)
		usage_error "$1 must not start with whitespace"
		;;
	'#'* | '!'* | '&'* | '*'* | '|'* | '>'* | '%'* | '@'* | '`'* | '"'* | "'"* | '?'* | ':'* | ','* | '{'* | '}'* | '-'*)
		first=$(printf '%s' "$2" | cut -c1)
		usage_error "$1 must not start with the YAML indicator '$first'"
		;;
	*' ')
		usage_error "$1 must not end with whitespace"
		;;
	esac
}

# abs_path_value FLAG VALUE checks a flag that names a path on the host.
abs_path_value() {
	deny_unsafe "$1" "$2"
	case "$2" in
	/*) ;;
	*) usage_error "$1 must be an absolute path, got '$2'" ;;
	esac
	case "$2" in
	*' '*) usage_error "$1 must not contain whitespace, got '$2'" ;;
	esac
}

# duration_value FLAG VALUE checks a Go duration string, refuses a zero and sets
# DURATION_US to its length in microseconds so a range check compares a number
# rather than the text spelling it. The grammar is time.ParseDuration's: a value
# the agent would refuse to parse, or a written zero (the agent rejects
# report_interval: 0s and pty.idle_timeout: 0s, and takes its default only when
# the key is absent), is refused here instead of at the agent's startup.
duration_value() {
	flag=$1
	text=$2
	deny_unsafe "$flag" "$text"
	if ! printf '%s' "$text" | grep -Eq '^([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+$'; then
		usage_error "$flag must be a Go duration such as 30s, 15m or 1h30m, got '$text'"
	fi
	case "$text" in
	*[1-9]*) ;;
	*) usage_error "$flag must be greater than zero; omit the flag for the default instead of passing 0s" ;;
	esac

	rest=$text
	total=0
	while [ -n "$rest" ]; do
		whole=${rest%%[!0-9]*}
		rest=${rest#"$whole"}
		whole=$(printf '%s' "$whole" | sed -e 's/^0*//')
		[ -n "$whole" ] || whole=0
		# Ten digits is 9,999,999,999 of any unit: far outside every bound below
		# and clamped so that one component can never overflow the arithmetic.
		[ "${#whole}" -le 10 ] || whole=1000000000
		fraction=0
		case "$rest" in
		.*)
			rest=${rest#.}
			digits=${rest%%[!0-9]*}
			rest=${rest#"$digits"}
			# Microseconds carry six decimal places; a longer fraction is
			# truncated rather than rounded up, so it can never be pushed past a
			# bound the duration itself is below.
			digits=$(printf '%s000000' "$digits" | cut -c1-6)
			digits=$(printf '%s' "$digits" | sed -e 's/^0*//')
			[ -n "$digits" ] || digits=0
			fraction=$digits
			;;
		esac
		case "$rest" in
		ns*) micros=1; divisor=1000; rest=${rest#ns} ;;
		us*) micros=1; divisor=1; rest=${rest#us} ;;
		µs*) micros=1; divisor=1; rest=${rest#µs} ;;
		μs*) micros=1; divisor=1; rest=${rest#μs} ;;
		ms*) micros=1000; divisor=1; rest=${rest#ms} ;;
		s*) micros=1000000; divisor=1; rest=${rest#s} ;;
		m*) micros=60000000; divisor=1; rest=${rest#m} ;;
		h*) micros=3600000000; divisor=1; rest=${rest#h} ;;
		*) usage_error "$flag must be a Go duration such as 30s, 15m or 1h30m, got '$text'" ;;
		esac
		total=$((total + whole * micros / divisor + fraction * micros / (1000000 * divisor)))
		# 10^13 microseconds is 115 days: past every bound checked here, and the
		# clamp keeps a duration naming a thousand years from overflowing.
		if [ "$total" -gt 10000000000000 ]; then
			total=10000000000000
		fi
	done
	DURATION_US=$total
}

# report_interval_value FLAG VALUE bounds the reporting interval to the range
# the agent enforces (config.MinReportInterval to config.MaxReportInterval), so
# an install cannot leave a unit whose first startup exits on a configuration
# the agent refuses. A faster cadence multiplies the control plane's write rate
# and shortens the alert windows it evaluates; a slower one is indistinguishable
# from a silent host inside the 90-second liveness threshold.
report_interval_value() {
	duration_value "$1" "$2"
	if [ "$DURATION_US" -lt 5000000 ] || [ "$DURATION_US" -gt 300000000 ]; then
		usage_error "$1 must be between 5s and 300s, got '$2'"
	fi
}

# positive_int_value FLAG VALUE checks a decimal integer above zero. A leading
# zero is refused too, so the value can never be read as an octal literal.
positive_int_value() {
	deny_unsafe "$1" "$2"
	case "$2" in
	*[!0-9]*) usage_error "$1 must be a decimal integer, got '$2'" ;;
	0*) usage_error "$1 must be a decimal integer greater than zero, without leading zeros, got '$2'" ;;
	esac
	# Ten digits keeps the range comparisons at the call sites inside a 64-bit
	# integer whatever the caller typed; nothing this installer bounds is larger.
	if [ "${#2}" -gt 10 ]; then
		usage_error "$1 is out of range, got '$2'"
	fi
}

# spool_max_bytes_value FLAG VALUE bounds the spool ceiling to the range the
# agent enforces (config.MinSpoolMaxBytes to config.MaxSpoolMaxBytes): below
# 1 MiB a typo disables spooling, above 1 GiB a typo fills the host's disk.
spool_max_bytes_value() {
	positive_int_value "$1" "$2"
	if [ "$2" -lt 1048576 ] || [ "$2" -gt 1073741824 ]; then
		usage_error "$1 must be between 1048576 (1 MiB) and 1073741824 (1 GiB), got '$2'"
	fi
}

# ulid_value FLAG VALUE checks a host id against the form the control plane
# issues and the hosts table enforces: 26 characters of Crockford base32, which
# leaves out I, L, O and U. The agent's Config.Validate enforces the same form
# at startup, so the installer refuses a mistyped id first — a usage error,
# exit 2 — instead of writing a configuration the unit fails on.
ulid_value() {
	deny_unsafe "$1" "$2"
	if ! printf '%s' "$2" | grep -Eq '^[0-9A-HJKMNP-TV-Z]{26}$'; then
		usage_error "$1 must be the 26-character ULID the control plane issued, got '$2'"
	fi
}

# registry_host_value FLAG VALUE mirrors the agent's own check on
# docker.registry_allowlist entries: a bare registry host, no scheme, no path
# and no port.
registry_host_value() {
	deny_unsafe "$1" "$2"
	case "$2" in
	*://*) usage_error "$1 entry '$2' must be a bare registry host without a scheme" ;;
	*/*) usage_error "$1 entry '$2' must be a bare registry host without a path" ;;
	*:*) usage_error "$1 entry '$2' must be a bare registry host without a port: the image-reference pattern admits ':' only as the tag separator" ;;
	esac
	case "$2" in
	*' '*) usage_error "$1 entry '$2' must not contain whitespace" ;;
	esac
}

# yaml_escape prints its argument escaped for a YAML double-quoted scalar. Only
# the backslash and the double quote need escaping; control characters were
# already refused by deny_unsafe.
yaml_escape() {
	printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g'
}

# yaml_scalar KEY FLAG VALUE prints `KEY: "<escaped VALUE>"`.
yaml_scalar() {
	printf '%s: "%s"\n' "$1" "$(yaml_escape "$3")"
}

# csv_items FLAG CSV CALLBACK runs CALLBACK FLAG ITEM once per comma-separated
# item of CSV and refuses an empty item. Pathname expansion is disabled while
# splitting, so a regular expression's '*' and '?' reach CALLBACK unchanged.
csv_items() {
	old_ifs=$IFS
	IFS=,
	set -f
	for entry in $2; do
		if [ -z "$entry" ]; then
			IFS=$old_ifs
			set +f
			usage_error "$1 must not contain an empty entry, got '$2'"
		fi
		"$3" "$1" "$entry"
	done
	IFS=$old_ifs
	set +f
}

# image_item_value checks one docker.image_allowlist entry: it is a regular
# expression, so only injection safety is checked here - the agent compiles and
# validates it at startup.
image_item_value() {
	deny_unsafe "$1" "$2"
}

# registry_list_value and image_list_value run the list checks before anything
# is written, so a bad entry fails the install without leaving a half-installed
# tree behind.
registry_list_value() {
	csv_items "$1" "$2" registry_host_value
}

image_list_value() {
	csv_items "$1" "$2" image_item_value
}

# label_pair_value checks one docker.container_label_filter entry the way the
# agent's own parser does: trim the segment, cut it at the first '=', trim the
# key, and require that key to be non-empty and free of whitespace. The value
# is left alone, because the agent allows '=' and spaces inside it. A filter
# the agent would refuse is refused here instead of installing a configuration
# whose every startup exits 1.
label_pair_value() {
	pair=$(printf '%s' "$2" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')
	case "$pair" in
	*=*) ;;
	*) usage_error "$1 entry '$2' must be a key=value pair" ;;
	esac
	key=${pair%%=*}
	key=$(printf '%s' "$key" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')
	[ -n "$key" ] || usage_error "$1 entry '$2' has an empty key"
	case "$key" in
	*[[:space:]]*) usage_error "$1 entry '$2' has a key containing whitespace" ;;
	esac
}

# label_filter_value rejects an unsafe filter and then checks each
# comma-separated pair. Word splitting drops a trailing empty field that the
# agent's split keeps, so a filter ending in ',' is refused here as well.
label_filter_value() {
	deny_unsafe "$1" "$2"
	case "$2" in
	*,) usage_error "$1 must not contain an empty entry, got '$2'" ;;
	esac
	csv_items "$1" "$2" label_pair_value
}

print_yaml_item() {
	printf '    - "%s"\n' "$(yaml_escape "$2")"
}

print_registry_item() {
	registry_host_value "$1" "$2"
	print_yaml_item "$1" "$2"
}

print_image_item() {
	image_item_value "$1" "$2"
	print_yaml_item "$1" "$2"
}

# ---------------------------------------------------------------------------
# Targets
# ---------------------------------------------------------------------------

# DESTDIR stages every written path. A trailing slash is dropped so the paths
# below never double up; DESTDIR=/ means the real root and is treated as unset.
DESTDIR="${DESTDIR:-}"
while [ "${DESTDIR%/}" != "$DESTDIR" ]; do
	DESTDIR="${DESTDIR%/}"
done
case "$DESTDIR" in
'' | /*) ;;
*) usage_error "DESTDIR must be an absolute path, got '$DESTDIR'" ;;
esac

script_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
unit_src="$script_dir/fleetview-agent.service"

if [ -z "$opt_binary" ]; then
	if [ -f "./fleetview-agent" ]; then
		opt_binary="./fleetview-agent"
	else
		opt_binary="$script_dir/fleetview-agent"
	fi
fi

# Configuration validation and the render/verbatim choice.
if [ "$upgrade" -eq 1 ]; then
	if [ -n "$opt_config" ] || [ "$render_flags_set" -eq 1 ]; then
		usage_error "--upgrade keeps the existing configuration: it cannot be combined with --config or the configuration flags. Edit /etc/fleetview/agent.yaml to change it, or run the installer again without --upgrade"
	fi
elif [ -n "$opt_config" ]; then
	if [ "$render_flags_set" -eq 1 ]; then
		usage_error "pass either --config PATH or the configuration flags, not both"
	fi
	if [ ! -f "$opt_config" ] || [ ! -r "$opt_config" ]; then
		usage_error "--config $opt_config is not a readable regular file"
	fi
else
	if [ -z "$opt_backend_url" ] || [ -z "$opt_host_id" ]; then
		usage_error "a fresh install needs either --config PATH or both --backend-url URL and --host-id ID (see --help)"
	fi
fi

# The binary is checked with the other flag values, after the required options
# are known to be present: a mistyped --binary is then reported as the bad
# command it is, before any precondition of this host is examined.
if [ ! -f "$opt_binary" ]; then
	usage_error "the agent binary $opt_binary is not there: pass --binary PATH"
fi

# Defaults the rendered file carries explicitly, so it names the paths the
# installer actually created.
token_path=${opt_token_file:-/etc/fleetview/agent.token}
state_path=${opt_state_dir:-/var/lib/fleetview}

# With --config the file is copied verbatim and never decoded here, but the
# state directory the installer creates and the token file its start-up check
# looks for have to be the ones the file names: read the top-level state_dir and
# token_file lines, and fall back to the documented defaults otherwise.
configured_path() {
	if [ -n "$opt_config" ]; then
		grep -m1 "^$1:" "$opt_config" 2>/dev/null |
			sed -e "s/^$1:[[:space:]]*//" -e 's/[[:space:]]*#.*$//' -e 's/[[:space:]]*$//' \
				-e 's/^"\(.*\)"$/\1/' -e "s/^'\(.*\)'\$/\1/"
	fi
}

if [ -z "$opt_state_dir" ] && [ -n "$opt_config" ]; then
	configured_state_dir=$(configured_path state_dir)
	case "$configured_state_dir" in
	/*)
		case "$configured_state_dir" in
		*' '*) ;;
		*) state_path=$configured_state_dir ;;
		esac
		;;
	esac
fi
if [ -z "$opt_token_file" ] && [ -n "$opt_config" ]; then
	configured_token_file=$(configured_path token_file)
	case "$configured_token_file" in
	/*)
		case "$configured_token_file" in
		*' '*) ;;
		*) token_path=$configured_token_file ;;
		esac
		;;
	esac
fi

if [ "$upgrade" -eq 0 ] && [ -z "$opt_config" ]; then
	deny_unsafe "--backend-url" "$opt_backend_url"
	case "$opt_backend_url" in
	http://* | https://*) ;;
	*) usage_error "--backend-url must be an absolute http:// or https:// URL, got '$opt_backend_url'" ;;
	esac
	case "$opt_backend_url" in
	*' '*) usage_error "--backend-url must not contain whitespace" ;;
	esac
	# The agent refuses a URL that carries credentials, because a URL error
	# would otherwise print them into the journal; refuse one here rather than
	# install a configuration the agent exits on at startup.
	url_authority=${opt_backend_url#*://}
	case "$url_authority" in
	*/*) url_authority=${url_authority%%/*} ;;
	esac
	case "$url_authority" in
	'') usage_error "--backend-url must include a host, got '$opt_backend_url'" ;;
	*@*) usage_error "--backend-url must not carry credentials" ;;
	esac
	ulid_value "--host-id" "$opt_host_id"

	abs_path_value "--token-file" "$token_path"
	abs_path_value "--state-dir" "$state_path"
	[ -z "$opt_report_interval" ] || report_interval_value "--report-interval" "$opt_report_interval"
	[ -z "$opt_spool_max_bytes" ] || spool_max_bytes_value "--spool-max-bytes" "$opt_spool_max_bytes"
	[ -z "$opt_docker_socket" ] || abs_path_value "--docker-socket" "$opt_docker_socket"
	[ -z "$opt_shell" ] || abs_path_value "--shell" "$opt_shell"
	[ -z "$opt_idle_timeout" ] || duration_value "--idle-timeout" "$opt_idle_timeout"
	[ -z "$opt_max_sessions" ] || positive_int_value "--max-sessions" "$opt_max_sessions"
	[ -z "$opt_registry_allowlist" ] || registry_list_value "--registry-allowlist" "$opt_registry_allowlist"
	[ -z "$opt_image_allowlist" ] || image_list_value "--image-allowlist" "$opt_image_allowlist"
	[ -z "$opt_container_label_filter" ] || label_filter_value "--container-label-filter" "$opt_container_label_filter"
fi

ETC_DIR="$DESTDIR/etc/fleetview"
CONFIG_FILE="$ETC_DIR/agent.yaml"
STATE_DIR="$DESTDIR$state_path"
TOKEN_HOST_PATH="$DESTDIR$token_path"
BIN_DIR="$DESTDIR/usr/local/bin"
BIN_PATH="$BIN_DIR/fleetview-agent"
UNIT_DIR="$DESTDIR/etc/systemd/system"
UNIT_PATH="$UNIT_DIR/fleetview-agent.service"

# --upgrade keeps the configuration it finds, so it needs one: refusing here,
# before anything is created and before any other precondition of this host is
# examined, leaves a host without an installation untouched and tells the
# operator what to do instead of what this host lacks.
if [ "$upgrade" -eq 1 ] && [ ! -f "$CONFIG_FILE" ]; then
	die "--upgrade expects an existing $CONFIG_FILE to keep: run the installer without --upgrade first"
fi

# Host preconditions. A staged install touches nothing on this host beyond the
# staging tree, so it needs neither root nor systemd.
if [ -z "$DESTDIR" ]; then
	if [ "$(id -u)" -ne 0 ]; then
		die "must be run as root to install on this host (set DESTDIR=<dir> to stage into a directory instead)"
	fi
	if [ "$no_unit" -eq 0 ] && [ "$no_start" -eq 0 ]; then
		if ! command -v systemctl >/dev/null 2>&1; then
			die "systemctl was not found, so this host has no systemd to install the unit with. Pass --no-unit to install the binary and configuration alone and supervise the agent yourself (the container image runs tini), or --no-start to write the unit without touching systemd"
		fi
		# A container can carry the systemctl binary with no booted systemd
		# behind it: is-system-running answers 'offline' there, and daemon-reload,
		# enable and start would each fail with their own error instead of naming
		# the actual problem.
		case "$(systemctl is-system-running 2>/dev/null || true)" in
		offline | '')
			die "systemd is not running on this host (systemctl is-system-running reports 'offline'), so no unit can be enabled or started. Pass --no-unit to install the binary and configuration alone, or --no-start to write the unit without touching systemd"
			;;
		esac
	fi
fi

if [ "$no_unit" -eq 0 ] && [ ! -f "$unit_src" ]; then
	die "the unit file $unit_src is missing: keep fleetview-agent.service beside install.sh (it is at the root of the release tarball), or pass --no-unit"
fi

# Temporary files are removed on every failure path.
tmp_config=""
tmp_binary=""
tmp_unit=""
cleanup() {
	[ -z "$tmp_config" ] || rm -f "$tmp_config"
	[ -z "$tmp_binary" ] || rm -f "$tmp_binary"
	[ -z "$tmp_unit" ] || rm -f "$tmp_unit"
}
trap cleanup EXIT HUP INT TERM

# ---------------------------------------------------------------------------
# User and group (real host only)
# ---------------------------------------------------------------------------

group_exists() {
	if command -v getent >/dev/null 2>&1; then
		getent group "$1" >/dev/null 2>&1
	else
		grep -q "^$1:" /etc/group
	fi
}

user_exists() {
	if command -v getent >/dev/null 2>&1; then
		getent passwd "$1" >/dev/null 2>&1
	else
		grep -q "^$1:" /etc/passwd
	fi
}

if [ -n "$DESTDIR" ]; then
	say "staging under $DESTDIR: the fleetview user and group are not created, ownership is not applied and systemctl is not run"
else
	if ! group_exists fleetview; then
		groupadd --system fleetview
		say "created the fleetview system group"
	fi
	if ! user_exists fleetview; then
		# The unit runs the agent as fleetview:fleetview, so the account gets
		# the group of that name, the state directory as its home and no shell.
		useradd --system --gid fleetview --home-dir /var/lib/fleetview --shell /usr/sbin/nologin fleetview
		say "created the fleetview system user"
	fi
	if group_exists docker; then
		# Docker socket access comes from this group and nothing else; a host
		# without the group simply keeps the agent out of it.
		if ! id -nG fleetview | tr ' ' '\n' | grep -qx docker; then
			usermod -aG docker fleetview
			say "added fleetview to the docker group"
		fi
	else
		say "note: this host has no docker group, so fleetview was not added to one; container operations stay unavailable until a Docker daemon with a docker group is installed"
	fi
fi

# ---------------------------------------------------------------------------
# Directories
# ---------------------------------------------------------------------------

# Parent directories (and the binary's directory) are created 0755, the usual
# mode for a system path, whatever the script's own umask is; the two Fleetview
# directories are then narrowed to the 0750 the configuration expects.
(
	umask 022
	mkdir -p "$ETC_DIR" "$STATE_DIR" "$BIN_DIR"
)
chmod 0750 "$ETC_DIR"
chmod 0750 "$STATE_DIR"
if [ -z "$DESTDIR" ]; then
	chown root:fleetview "$ETC_DIR"
	chown fleetview:fleetview "$STATE_DIR"
fi

# ---------------------------------------------------------------------------
# Binary
# ---------------------------------------------------------------------------

abs_parent() {
	printf '%s' "$(CDPATH='' cd -- "$(dirname -- "$1")" && pwd)/$(basename -- "$1")"
}

if [ -e "$BIN_PATH" ] && [ "$(abs_parent "$opt_binary")" = "$(abs_parent "$BIN_PATH")" ]; then
	# Installing from the destination itself: nothing to copy, just make sure
	# the mode is right.
	chmod 0755 "$BIN_PATH"
	say "kept $BIN_PATH in place (mode 0755)"
else
	tmp_binary="$BIN_PATH.new.$$"
	install -m 0755 "$opt_binary" "$tmp_binary"
	# A rename replaces the file atomically, so an agent restarted by --upgrade
	# never sees a half-written binary and a running one keeps its old inode.
	mv -f "$tmp_binary" "$BIN_PATH"
	tmp_binary=""
	say "installed $BIN_PATH (mode 0755)"
fi
if [ -z "$DESTDIR" ]; then
	chown root:root "$BIN_PATH"
fi

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

# render_config prints the agent.yaml a flag-only install writes. Every key a
# flag did not set is left out rather than written as a zero, because the agent
# refuses a written zero and takes its default only when the key is absent.
render_config() {
	cat <<'EOF'
# Fleetview host agent configuration, rendered by deploy/agent/install.sh.
#
# Only the keys the installer was given are written here; a key left out takes
# the default the agent documents in deploy/agent/agent.yaml.example, which is
# also the reference for the full key set. log_sources, deployment_targets,
# service_checks and the acceptance-only synthetic block have no install flag:
# add them to this file by hand, or manage the three lists from the dashboard,
# whose config.sync push replaces them wholesale and persists the result to
# <state_dir>/config.effective.json.
#
# The decoder is strict: an unknown key stops the agent at startup.
EOF
	yaml_scalar backend_url --backend-url "$opt_backend_url"
	yaml_scalar host_id --host-id "$opt_host_id"
	yaml_scalar token_file --token-file "$token_path"
	if [ -n "$opt_report_interval" ]; then
		yaml_scalar report_interval --report-interval "$opt_report_interval"
	fi
	yaml_scalar state_dir --state-dir "$state_path"
	if [ -n "$opt_spool_max_bytes" ]; then
		printf 'spool_max_bytes: %s\n' "$opt_spool_max_bytes"
	fi
	if [ -n "$opt_shell" ] || [ -n "$opt_idle_timeout" ] || [ -n "$opt_max_sessions" ]; then
		printf 'pty:\n'
		if [ -n "$opt_shell" ]; then
			yaml_scalar '  shell' --shell "$opt_shell"
		fi
		if [ -n "$opt_idle_timeout" ]; then
			yaml_scalar '  idle_timeout' --idle-timeout "$opt_idle_timeout"
		fi
		if [ -n "$opt_max_sessions" ]; then
			printf '  max_sessions: %s\n' "$opt_max_sessions"
		fi
	fi
	if [ -n "$opt_docker_socket" ] || [ -n "$opt_registry_allowlist" ] || [ -n "$opt_image_allowlist" ] || [ -n "$opt_container_label_filter" ]; then
		printf 'docker:\n'
		if [ -n "$opt_docker_socket" ]; then
			yaml_scalar '  socket_path' --docker-socket "$opt_docker_socket"
		fi
		if [ -n "$opt_registry_allowlist" ]; then
			printf '  registry_allowlist:\n'
			csv_items --registry-allowlist "$opt_registry_allowlist" print_registry_item
		fi
		if [ -n "$opt_image_allowlist" ]; then
			printf '  image_allowlist:\n'
			csv_items --image-allowlist "$opt_image_allowlist" print_image_item
		fi
		if [ -n "$opt_container_label_filter" ]; then
			yaml_scalar '  container_label_filter' --container-label-filter "$opt_container_label_filter"
		fi
	fi
}

if [ "$upgrade" -eq 1 ]; then
	say "kept $CONFIG_FILE unchanged (--upgrade)"
elif [ -n "$opt_config" ]; then
	if [ -f "$CONFIG_FILE" ] && [ "$(abs_parent "$opt_config")" = "$(abs_parent "$CONFIG_FILE")" ]; then
		# --config names the destination itself, which is how an operator
		# re-applies the mode and ownership of a file already in place.
		chmod 0640 "$CONFIG_FILE"
		if [ -z "$DESTDIR" ]; then
			chown root:fleetview "$CONFIG_FILE"
		fi
		say "kept $CONFIG_FILE in place (mode 0640)"
	else
		tmp_config="$CONFIG_FILE.installing.$$"
		cp "$opt_config" "$tmp_config"
		chmod 0640 "$tmp_config"
		if [ -z "$DESTDIR" ]; then
			chown root:fleetview "$tmp_config"
		fi
		mv -f "$tmp_config" "$CONFIG_FILE"
		tmp_config=""
		say "installed $CONFIG_FILE verbatim from $opt_config (mode 0640)"
	fi
else
	tmp_config="$CONFIG_FILE.installing.$$"
	render_config >"$tmp_config"
	chmod 0640 "$tmp_config"
	if [ -z "$DESTDIR" ]; then
		chown root:fleetview "$tmp_config"
	fi
	mv -f "$tmp_config" "$CONFIG_FILE"
	tmp_config=""
	say "wrote $CONFIG_FILE from the install flags (mode 0640)"
fi

# ---------------------------------------------------------------------------
# Unit and service
# ---------------------------------------------------------------------------

if [ "$no_unit" -eq 1 ]; then
	say "the systemd unit was not installed (--no-unit)"
else
	(
		umask 022
		mkdir -p "$UNIT_DIR"
	)
	tmp_unit="$UNIT_PATH.installing.$$"
	cp "$unit_src" "$tmp_unit"
	chmod 0644 "$tmp_unit"
	if [ -z "$DESTDIR" ]; then
		chown root:root "$tmp_unit"
	fi
	mv -f "$tmp_unit" "$UNIT_PATH"
	tmp_unit=""
	say "installed $UNIT_PATH (mode 0644)"
fi

if [ -n "$DESTDIR" ]; then
	say "staged: nothing was enabled or started; apply ownership (root:fleetview for /etc/fleetview and agent.yaml, fleetview:fleetview for $state_path) when the package lands on the target host"
elif [ "$no_unit" -eq 1 ]; then
	say "no unit was installed, so nothing was enabled or started"
elif [ "$no_start" -eq 1 ]; then
	say "--no-start: $UNIT_PATH was written but not enabled or started"
else
	systemctl daemon-reload
	systemctl enable fleetview-agent.service
	if systemctl is-active --quiet fleetview-agent.service; then
		systemctl restart fleetview-agent.service
		say "restarted fleetview-agent.service"
	else
		systemctl start fleetview-agent.service
		say "started fleetview-agent.service"
	fi
	# The first start is the only place an unusable configuration, an unreadable
	# token or a refused control plane shows up, so an automated install must not
	# report success over a unit that never came up. A Restart=always unit whose
	# process exited is 'activating', not 'active', and the one-second wait
	# before the first poll keeps a process that dies on exec from being read as
	# freshly started.
	waited=0
	unit_active=0
	while [ "$waited" -lt 5 ]; do
		sleep 1
		waited=$((waited + 1))
		if systemctl is-active --quiet fleetview-agent.service; then
			unit_active=1
			break
		fi
	done
	if [ "$unit_active" -eq 0 ]; then
		if [ -e "$TOKEN_HOST_PATH" ]; then
			die "fleetview-agent.service did not come up; read its first lines with 'journalctl -u fleetview-agent -n 20' and correct what they name, then 'systemctl reset-failed fleetview-agent && systemctl start fleetview-agent'"
		fi
		# Without a token the agent exits 1 on purpose and systemd retries the
		# unit every five seconds, which is the documented two-step install:
		# install, then write the token. It is not a failure of the install
		# itself, but the retries are not endless either: the unit's start limit
		# (five starts in a minute) is reached about twenty seconds in, so the
		# unit then stays failed and a token written after that window needs
		# 'systemctl reset-failed fleetview-agent && systemctl start
		# fleetview-agent'.
		say "warning: fleetview-agent.service is not active because $token_path does not exist yet; the agent exits on purpose and systemd retries it every five seconds, but after five starts in a minute (about twenty seconds) the unit reaches its start limit and stays failed, so write this host's one-time token into it (mode 0600, owned by fleetview) and run 'systemctl reset-failed fleetview-agent && systemctl start fleetview-agent' - or write it inside that window and the next scheduled start succeeds on its own"
	fi
fi

# ---------------------------------------------------------------------------
# What the operator still has to do
# ---------------------------------------------------------------------------

if [ "$upgrade" -eq 0 ] && [ -z "$opt_config" ] && [ ! -e "$TOKEN_HOST_PATH" ]; then
	say "note: $token_path does not exist yet. Write this host's one-time agent token into it (mode 0600, owned by fleetview) before the agent can authenticate; install.sh never creates, reads or prints the token"
fi

if [ -z "$DESTDIR" ]; then
	if [ "$no_unit" -eq 1 ]; then
		say "next: supervise the agent yourself, or run it in the foreground with '$BIN_PATH --config $CONFIG_FILE'"
	else
		say "next: the host appears up in the dashboard within one report interval of its first report (30s unless report_interval says otherwise); follow the agent with 'journalctl -u fleetview-agent -f'"
	fi
	if [ "$upgrade" -eq 0 ]; then
		say "next: running this installer again with --upgrade replaces the binary and the unit alone, keeping $CONFIG_FILE, the token file and the state directory"
	fi
fi
