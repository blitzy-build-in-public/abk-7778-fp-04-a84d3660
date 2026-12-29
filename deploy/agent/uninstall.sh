#!/bin/sh
#
# deploy/agent/uninstall.sh - remove the Fleetview host agent from one host.
#
# What it does:
#   1. stops the fleetview-agent.service unit and disables it so it does not
#      come back at the next boot,
#   2. removes /etc/systemd/system/fleetview-agent.service and reloads systemd,
#   3. removes the binary at /usr/local/bin/fleetview-agent.
#
# Everything it removes is tolerated being absent already, so running it twice,
# or on a host where only part of the installation is left, succeeds.
#
# Without --purge the host keeps /etc/fleetview (the configuration and the agent
# token) and the state directory (the spool and the log tailer positions), which
# is what an upgrade or a reinstall picks up again.
#
# With --purge the host is left as it was before the agent was installed: the
# whole /etc/fleetview directory (including the agent token), the state
# directory and the fleetview system user and group are removed. That is not
# reversible: the token is deleted and the host has to be enrolled again to come
# back.
#
# The script is prompts-free, must run as root on a real host, and never prints
# or copies the agent token.
#
# DESTDIR=<dir> removes the files under <dir> instead of the host's own tree,
# which is how a staged installation is torn down: no systemctl call is made and
# no user or group is deleted.
#
# Examples:
#   ./uninstall.sh                 # stop, disable, remove the unit and binary
#   ./uninstall.sh --purge         # ... and the config, token, state and user
#   DESTDIR=/tmp/stage ./uninstall.sh --purge

set -eu
umask 027

PROG=$(basename "$0")

usage() {
	cat <<'EOF'
Usage: uninstall.sh [OPTIONS]

Stop and remove the Fleetview host agent. Prompts-free and safe to re-run.

Options:
  --purge            Also remove /etc/fleetview (configuration and agent token),
                     the state directory and the fleetview system user and
                     group. Without --purge they stay in place.
  --state-dir PATH   State directory to remove with --purge (default:
                     /var/lib/fleetview). Pass the value install.sh was given
                     with --state-dir if it was not the default.
  -h, --help         Show this help and exit.

Environment:
  DESTDIR=<dir>      Remove the files under <dir>: the unit and binary are
                     deleted from the staged tree, systemctl is not called, and
                     no user or group is deleted. --purge also removes the
                     staged /etc/fleetview and state directory. Must be an
                     absolute path.

Always removed: the unit /etc/systemd/system/fleetview-agent.service (and the
service is stopped and disabled first) and the binary
/usr/local/bin/fleetview-agent. Run as root unless DESTDIR is set.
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

purge=0
state_path=/var/lib/fleetview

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
	--purge)
		purge=1
		shift
		;;
	--state-dir)
		need_value "$1" $# "${2:-}"
		state_path=$2
		shift 2
		;;
	*)
		printf '%s: error: unknown option %s\n\n' "$PROG" "$1" >&2
		usage >&2
		exit 2
		;;
	esac
done

case "$state_path" in
/*) ;;
*) die "--state-dir must be an absolute path, got '$state_path'" ;;
esac
if [ "$(printf '%s' "$state_path" | LC_ALL=C tr -d '\000-\037\177')" != "$state_path" ]; then
	die "--state-dir must not contain control characters or newlines"
fi
case "$state_path" in
*' '*) die "--state-dir must not contain whitespace, got '$state_path'" ;;
esac
# Never let --purge name the filesystem root or a bare top-level directory: the
# value comes from an argument and is handed to rm -rf.
case "${state_path%/}" in
'' | /bin | /boot | /dev | /etc | /home | /lib | /lib64 | /media | /mnt | /opt | /proc | /root | /run | /sbin | /srv | /sys | /tmp | /usr | /var)
	die "--state-dir '$state_path' is not a state directory it is safe to remove; pass the directory install.sh created (default /var/lib/fleetview)"
	;;
esac

DESTDIR="${DESTDIR:-}"
while [ "${DESTDIR%/}" != "$DESTDIR" ]; do
	DESTDIR="${DESTDIR%/}"
done
case "$DESTDIR" in
'' | /*) ;;
*) die "DESTDIR must be an absolute path, got '$DESTDIR'" ;;
esac

if [ -z "$DESTDIR" ] && [ "$(id -u)" -ne 0 ]; then
	die "must be run as root to uninstall from this host (set DESTDIR=<dir> to tear down a staged tree instead)"
fi

UNIT_PATH="$DESTDIR/etc/systemd/system/fleetview-agent.service"
BIN_PATH="$DESTDIR/usr/local/bin/fleetview-agent"
ETC_DIR="$DESTDIR/etc/fleetview"
STATE_DIR="$DESTDIR$state_path"
UNIT_NAME=fleetview-agent.service

# systemd is only touched when this is a real host that runs it: a container has
# the systemctl binary without a booted systemd, where every call would fail.
have_systemd() {
	[ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1
}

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

# ---------------------------------------------------------------------------
# Unit and binary
# ---------------------------------------------------------------------------

if [ -n "$DESTDIR" ]; then
	say "staging under $DESTDIR: systemctl is not called and no user or group is deleted"
elif have_systemd; then
	if systemctl is-active --quiet "$UNIT_NAME" 2>/dev/null; then
		systemctl stop "$UNIT_NAME"
		say "stopped $UNIT_NAME"
	else
		say "$UNIT_NAME is not running"
	fi
	if systemctl is-enabled --quiet "$UNIT_NAME" 2>/dev/null; then
		systemctl disable "$UNIT_NAME"
		say "disabled $UNIT_NAME"
	else
		say "$UNIT_NAME is not enabled"
	fi
else
	say "systemd is not running on this host: nothing was stopped or disabled. Stop the agent process yourself if something still supervises it"
fi

if [ -e "$UNIT_PATH" ]; then
	rm -f "$UNIT_PATH"
	say "removed $UNIT_PATH"
else
	say "no unit file at $UNIT_PATH"
fi

if [ -z "$DESTDIR" ] && have_systemd; then
	systemctl daemon-reload
	say "reloaded the systemd manager configuration"
fi

if [ -e "$BIN_PATH" ]; then
	rm -f "$BIN_PATH"
	say "removed $BIN_PATH"
else
	say "no binary at $BIN_PATH"
fi

# ---------------------------------------------------------------------------
# Configuration, token, state and account (--purge only)
# ---------------------------------------------------------------------------

if [ "$purge" -eq 1 ]; then
	if [ -e "$ETC_DIR" ]; then
		rm -rf "$ETC_DIR"
		say "removed $ETC_DIR, including the agent token"
	else
		say "no configuration directory at $ETC_DIR"
	fi
	if [ -e "$STATE_DIR" ]; then
		rm -rf "$STATE_DIR"
		say "removed the state directory $STATE_DIR"
	else
		say "no state directory at $STATE_DIR"
	fi

	if [ -z "$DESTDIR" ]; then
		if user_exists fleetview; then
			if ! userdel fleetview; then
				die "the fleetview user could not be removed: it may still have running processes. The other removals are done; remove the account with 'userdel fleetview' once nothing runs as it"
			fi
			say "removed the fleetview user"
		else
			say "no fleetview user to remove"
		fi
		if group_exists fleetview; then
			if ! groupdel fleetview; then
				die "the fleetview group still has members and was left in place; remove it with 'groupdel fleetview' when it is empty"
			fi
			say "removed the fleetview group"
		else
			say "no fleetview group to remove"
		fi
	fi
else
	say "kept $ETC_DIR (configuration and token) and $STATE_DIR: pass --purge to remove them as well"
fi
