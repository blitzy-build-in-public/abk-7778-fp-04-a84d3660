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
  --no-start          Install the unit but do not reload systemd, enable it or
                      start/restart it.
  --upgrade           Replace the binary and unit and restart the unit, leaving
                      /etc/fleetview/agent.yaml, the token file and the state
                      directory exactly as they are. Cannot be combined with
                      --config or the configuration flags; edit agent.yaml and
                      re-run without --upgrade to change the configuration.

Configuration - pass either --config or the render flags, never both:
  --config PATH       Install PATH verbatim as /etc/fleetview/agent.yaml. The
                      agent validates it at startup.
  --backend-url URL   backend_url: absolute http:// or https:// URL of the
                      control plane. Required without --config.
  --host-id ID        host_id: this host's ULID, as issued by the control plane.
                      Required without --config.
  --token-file PATH   token_file (default: /etc/fleetview/agent.token).
  --state-dir PATH    state_dir (default: /var/lib/fleetview). The directory is
                      created, owned by fleetview, mode 0750.
  --report-interval D report_interval as a Go duration (default: 30s; the agent
                      accepts 5s to 300s).
  --spool-max-bytes N spool_max_bytes (default: 67108864, 64 MiB; the agent
                      accepts 1 MiB to 1 GiB).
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
                      the whole Docker daemon).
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

Exit status is 0 when the agent is installed (and started, unless --no-start,
--no-unit or DESTDIR apply) and non-zero on any failure.
EOF
}

die() {
	printf '%s: error: %s\n' "$PROG" "$*" >&2
	exit 1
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
	[ "$2" -ge 2 ] || die "$1 needs a value (see --help)"
	[ -n "$3" ] || die "$1 needs a non-empty value"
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
	--config)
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
	--no-unit)
		no_unit=1
		shift
		;;
	--no-start)
		no_start=1
		shift
		;;
	*)
		printf '%s: error: unknown option %s\n\n' "$PROG" "$1" >&2
		usage >&2
		exit 2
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
		die "$1 needs a non-empty value"
	fi
	if [ "$(printf '%s' "$2" | LC_ALL=C tr -d '\000-\037\177')" != "$2" ]; then
		die "$1 must be a single line: tabs, carriage returns and newlines are refused"
	fi
	case "$2" in
	' '*)
		die "$1 must not start with whitespace"
		;;
	'#'* | '!'* | '&'* | '*'* | '|'* | '>'* | '%'* | '@'* | '`'* | '"'* | "'"* | '?'* | ':'* | ','* | '{'* | '}'* | '-'*)
		first=$(printf '%s' "$2" | cut -c1)
		die "$1 must not start with the YAML indicator '$first'"
		;;
	*' ')
		die "$1 must not end with whitespace"
		;;
	esac
}

# abs_path_value FLAG VALUE checks a flag that names a path on the host.
abs_path_value() {
	deny_unsafe "$1" "$2"
	case "$2" in
	/*) ;;
	*) die "$1 must be an absolute path, got '$2'" ;;
	esac
	case "$2" in
	*' '*) die "$1 must not contain whitespace, got '$2'" ;;
	esac
}

# duration_value FLAG VALUE checks a Go duration string, and refuses a zero: the
# agent rejects a written zero (report_interval: 0s, pty.idle_timeout: 0s) and
# takes its default only when the key is absent.
duration_value() {
	deny_unsafe "$1" "$2"
	if ! printf '%s' "$2" | grep -Eq '^([0-9]+(\.[0-9]+)?(ns|us|µs|ms|s|m|h))+$'; then
		die "$1 must be a Go duration such as 30s, 15m or 1h30m, got '$2'"
	fi
	case "$2" in
	*[1-9]*) ;;
	*) die "$1 must be greater than zero; omit the flag for the default instead of passing 0s" ;;
	esac
}

# positive_int_value FLAG VALUE checks a decimal integer above zero. A leading
# zero is refused too, so the value can never be read as an octal literal.
positive_int_value() {
	deny_unsafe "$1" "$2"
	case "$2" in
	*[!0-9]*) die "$1 must be a decimal integer, got '$2'" ;;
	0*) die "$1 must be a decimal integer greater than zero, without leading zeros, got '$2'" ;;
	esac
}

# registry_host_value FLAG VALUE mirrors the agent's own check on
# docker.registry_allowlist entries: a bare registry host, no scheme, no path
# and no port.
registry_host_value() {
	deny_unsafe "$1" "$2"
	case "$2" in
	*://*) die "$1 entry '$2' must be a bare registry host without a scheme" ;;
	*/*) die "$1 entry '$2' must be a bare registry host without a path" ;;
	*:*) die "$1 entry '$2' must be a bare registry host without a port: the image-reference pattern admits ':' only as the tag separator" ;;
	esac
	case "$2" in
	*' '*) die "$1 entry '$2' must not contain whitespace" ;;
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
			die "$1 must not contain an empty entry, got '$2'"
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
*) die "DESTDIR must be an absolute path, got '$DESTDIR'" ;;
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
		die "--upgrade keeps the existing configuration: it cannot be combined with --config or the configuration flags. Edit /etc/fleetview/agent.yaml to change it, or run the installer again without --upgrade"
	fi
elif [ -n "$opt_config" ]; then
	if [ "$render_flags_set" -eq 1 ]; then
		die "pass either --config PATH or the configuration flags, not both"
	fi
	if [ ! -f "$opt_config" ]; then
		die "--config $opt_config is not a readable regular file"
	fi
else
	if [ -z "$opt_backend_url" ] || [ -z "$opt_host_id" ]; then
		die "a fresh install needs either --config PATH or both --backend-url URL and --host-id ID (see --help)"
	fi
fi

# Defaults the rendered file carries explicitly, so it names the paths the
# installer actually created.
token_path=${opt_token_file:-/etc/fleetview/agent.token}
state_path=${opt_state_dir:-/var/lib/fleetview}

# With --config the file is copied verbatim and never decoded here, but the
# state directory the installer creates has to be the one the file names: read
# its top-level state_dir line when there is one and it is a plain absolute path,
# and fall back to the documented default otherwise.
if [ -z "$opt_state_dir" ] && [ -n "$opt_config" ]; then
	configured_state_dir=$(
		grep -m1 '^state_dir:' "$opt_config" |
			sed -e 's/^state_dir:[[:space:]]*//' -e 's/[[:space:]]*#.*$//' -e 's/[[:space:]]*$//' \
				-e 's/^"\(.*\)"$/\1/' -e "s/^'\(.*\)'\$/\1/"
	)
	case "$configured_state_dir" in
	/*)
		case "$configured_state_dir" in
		*' '*) ;;
		*) state_path=$configured_state_dir ;;
		esac
		;;
	esac
fi

if [ "$upgrade" -eq 0 ] && [ -z "$opt_config" ]; then
	deny_unsafe "--backend-url" "$opt_backend_url"
	case "$opt_backend_url" in
	http://* | https://*) ;;
	*) die "--backend-url must be an absolute http:// or https:// URL, got '$opt_backend_url'" ;;
	esac
	case "$opt_backend_url" in
	*' '*) die "--backend-url must not contain whitespace" ;;
	esac
	deny_unsafe "--host-id" "$opt_host_id"
	case "$opt_host_id" in
	*' '*) die "--host-id must not contain whitespace" ;;
	esac

	abs_path_value "--token-file" "$token_path"
	abs_path_value "--state-dir" "$state_path"
	[ -z "$opt_report_interval" ] || duration_value "--report-interval" "$opt_report_interval"
	[ -z "$opt_spool_max_bytes" ] || positive_int_value "--spool-max-bytes" "$opt_spool_max_bytes"
	[ -z "$opt_docker_socket" ] || abs_path_value "--docker-socket" "$opt_docker_socket"
	[ -z "$opt_shell" ] || abs_path_value "--shell" "$opt_shell"
	[ -z "$opt_idle_timeout" ] || duration_value "--idle-timeout" "$opt_idle_timeout"
	[ -z "$opt_max_sessions" ] || positive_int_value "--max-sessions" "$opt_max_sessions"
	[ -z "$opt_registry_allowlist" ] || registry_list_value "--registry-allowlist" "$opt_registry_allowlist"
	[ -z "$opt_image_allowlist" ] || image_list_value "--image-allowlist" "$opt_image_allowlist"
	[ -z "$opt_container_label_filter" ] || deny_unsafe "--container-label-filter" "$opt_container_label_filter"
fi

# Host preconditions. A staged install touches nothing on this host beyond the
# staging tree, so it needs neither root nor systemd.
if [ -z "$DESTDIR" ]; then
	if [ "$(id -u)" -ne 0 ]; then
		die "must be run as root to install on this host (set DESTDIR=<dir> to stage into a directory instead)"
	fi
	if [ "$no_unit" -eq 0 ] && [ "$no_start" -eq 0 ] && ! command -v systemctl >/dev/null 2>&1; then
		die "systemctl was not found, so this host has no systemd to install the unit with. Pass --no-unit to install the binary and configuration alone and supervise the agent yourself (the container image runs tini), or --no-start to write the unit without touching systemd"
	fi
fi

if [ "$no_unit" -eq 0 ] && [ ! -f "$unit_src" ]; then
	die "the unit file $unit_src is missing: keep fleetview-agent.service beside install.sh (it is at the root of the release tarball), or pass --no-unit"
fi
if [ ! -f "$opt_binary" ]; then
	die "the agent binary $opt_binary is not there: pass --binary PATH"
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
# before anything is created, leaves a host without an installation untouched.
if [ "$upgrade" -eq 1 ] && [ ! -f "$CONFIG_FILE" ]; then
	die "--upgrade expects an existing $CONFIG_FILE to keep: run the installer without --upgrade first"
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
	say "--no-unit: the systemd unit was not installed"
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
fi

# ---------------------------------------------------------------------------
# What the operator still has to do
# ---------------------------------------------------------------------------

if [ "$upgrade" -eq 0 ] && [ -z "$opt_config" ] && [ ! -e "$TOKEN_HOST_PATH" ]; then
	say "note: $token_path does not exist yet. Write this host's one-time agent token into it (mode 0600, owned by fleetview) before the agent can authenticate; install.sh never creates, reads or prints the token"
fi
