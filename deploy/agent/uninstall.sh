#!/bin/sh
#
# deploy/agent/uninstall.sh - remove the Fleetview host agent from one host.
#
# The inverse of deploy/agent/install.sh, in the order that leaves nothing
# behind to bring the agent back:
#   1. stops fleetview-agent.service and then disables it, so a unit that is
#      still enabled cannot start the agent again at the next boot,
#   2. removes /etc/systemd/system/fleetview-agent.service, reloads systemd and
#      clears the failed state the unit can leave in the manager,
#   3. removes the binary at /usr/local/bin/fleetview-agent.
#
# Every removal tolerates the thing already being absent, so a second run, or a
# run on a host where only part of the installation is left, exits 0.
#
# Without --purge the host keeps its identity: /etc/fleetview (agent.yaml and
# the 0600 agent token) and the state directory /var/lib/fleetview (the spool of
# reports the control plane never received, the persisted sequence, the tailer
# positions.json and config.effective.json). That is what a reinstall or
# install.sh --upgrade picks up again.
#
# With --purge the host returns to its pre-install state: the configuration, the
# token, the state directory and the fleetview system account and group are all
# removed. It is not reversible - the token is gone, so the host has to be
# enrolled again (a new host record and a new one-time token) before an agent
# can report.
#
# --no-systemd is for a host where systemd does not supervise the agent (the
# container image runs tini): no systemctl call is made and the unit file is left
# where it is, so the installed files alone are removed.
#
# Whichever options are given, the agent token stays valid in the control plane
# until it is revoked there: the last line this script prints says so. The script
# never reads, copies or prints the token itself.
#
# DESTDIR=<dir> removes the files under <dir> instead of the host's own tree,
# which is how a staged installation is torn down: systemctl is not called and no
# user or group is deleted.
#
# Exit status is 0 on success (including nothing to remove), 1 when a
# precondition of this host is not met (not root, no systemd to stop the unit
# with) and 2 when an option or a value for one is refused.
#
# Examples:
#   ./uninstall.sh --no-systemd    # host without systemd: remove the files alone
#   sudo ./uninstall.sh            # stop, disable, remove the unit and binary
#   sudo ./uninstall.sh --purge    # ... and the config, token, state and account
#   DESTDIR=/tmp/stage ./uninstall.sh --purge

set -eu
umask 027

PROG=uninstall
UNIT_NAME=fleetview-agent.service

usage() {
	cat <<'EOF'
Usage: uninstall.sh [OPTIONS]

Stop and remove the Fleetview host agent. Prompts-free and safe to re-run.

Options:
  --purge            Also remove /etc/fleetview (configuration and agent token),
                     the state directory and the fleetview system account and
                     group. Without --purge they stay in place.
  --no-systemd       Do not touch systemd at all: no systemctl call is made and
                     the unit file is left where it is. Use on a host that does
                     not run systemd, such as the container image where tini
                     supervises the agent.
  --state-dir PATH   State directory that --purge removes (default:
                     /var/lib/fleetview). Pass the value install.sh was given
                     with --state-dir if it was not the default.
  -h, --help         Show this help and exit.

Environment:
  DESTDIR=<dir>      Remove the files under <dir> instead of the host's tree:
                     the binary and the unit file are deleted from the staged
                     tree, systemctl is not called and no user or group is
                     deleted. --purge also removes the staged /etc/fleetview and
                     state directory. Must be an absolute path.

Removed: the binary /usr/local/bin/fleetview-agent. Removed unless --no-systemd:
the unit file /etc/systemd/system/fleetview-agent.service, after the service is
stopped and then disabled. Run as root unless DESTDIR is set.

The agent token is never read or printed. It stays valid in the control plane
until it is revoked there: POST /hosts/{id}/token in the dashboard rotates it.
EOF
}

# die CODE MESSAGE writes one sentence to stderr and exits with CODE. The code
# separates a command this script refuses (2: a mistyped option or value) from a
# host it cannot carry the removal out on (1), so an automation wrapper can tell
# the two apart without parsing the message.
die() {
	code=$1
	shift
	printf '%s: error: %s\n' "$PROG" "$*" >&2
	exit "$code"
}

say() {
	printf '%s: %s\n' "$PROG" "$*"
}

# ---------------------------------------------------------------------------
# Options
# ---------------------------------------------------------------------------

purge=0
no_systemd=0
state_path=/var/lib/fleetview

need_value() {
	[ "$2" -ge 2 ] || die 2 "$1 needs a value (see --help)"
	[ -n "$3" ] || die 2 "$1 needs a non-empty value"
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
	--no-systemd)
		no_systemd=1
		shift
		;;
	--state-dir)
		need_value "$1" "$#" "${2:-}"
		state_path=$2
		shift 2
		;;
	*)
		die 2 "unknown option '$1' (--help lists the options)"
		;;
	esac
done

# state_path is the one argument that reaches rm -rf, so it is checked before
# anything else happens: an absolute path, no control characters, no whitespace,
# and no component that could walk it out of the directory install.sh created.
case "$state_path" in
/*) ;;
*) die 2 "--state-dir must be an absolute path, got '$state_path'" ;;
esac
if [ "$(printf '%s' "$state_path" | LC_ALL=C tr -d '\000-\037\177')" != "$state_path" ]; then
	die 2 "--state-dir must not contain control characters or newlines"
fi
case "$state_path" in
*' '*) die 2 "--state-dir must not contain whitespace, got '$state_path'" ;;
esac
# A trailing slash names the same directory, so it is dropped before the depth
# and component checks rather than refused.
while [ "${state_path%/}" != "$state_path" ]; do
	state_path="${state_path%/}"
done
if [ -z "$state_path" ]; then
	die 2 "--state-dir '/' is not a state directory to remove (default /var/lib/fleetview)"
fi
case "$state_path" in
*//*) die 2 "--state-dir must not contain an empty path component, got '$state_path'" ;;
*/../* | */..) die 2 "--state-dir must not contain a '..' component, got '$state_path'" ;;
*/./* | */. ) die 2 "--state-dir must not contain a '.' component, got '$state_path'" ;;
esac
case "${state_path#/}" in
*/*) ;;
*) die 2 "--state-dir '$state_path' is a top-level directory, not a state directory to remove (default /var/lib/fleetview)" ;;
esac
case "$state_path" in
/etc | /etc/fleetview | /home | /opt | /root | /run | /srv | /tmp | /usr/local | /usr/local/bin | /var | /var/lib | /var/log | /var/run | /var/tmp)
	die 2 "--state-dir '$state_path' is a system directory, not a state directory to remove (default /var/lib/fleetview)"
	;;
esac

# DESTDIR stages every path. A trailing slash is dropped so the paths below
# never double up; DESTDIR=/ is the real root and is treated as unset.
DESTDIR="${DESTDIR:-}"
while [ "${DESTDIR%/}" != "$DESTDIR" ]; do
	DESTDIR="${DESTDIR%/}"
done
case "$DESTDIR" in
'' | /*) ;;
*) die 2 "DESTDIR must be an absolute path, got '$DESTDIR'" ;;
esac

# A staged teardown touches nothing on this host beyond the staging tree, so it
# needs no root.
if [ -z "$DESTDIR" ] && [ "$(id -u)" -ne 0 ]; then
	die 1 "must be run as root to remove the agent from this host (set DESTDIR=<dir> to tear down a staged tree instead)"
fi

UNIT_PATH="$DESTDIR/etc/systemd/system/$UNIT_NAME"
BIN_PATH="$DESTDIR/usr/local/bin/fleetview-agent"
ETC_DIR="$DESTDIR/etc/fleetview"
STATE_DIR="$DESTDIR$state_path"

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
# Whether systemd is this script's to touch
#
# --no-systemd turns both off: on a host where something else supervises the
# agent the unit file is not the agent's to remove, and a unit file left over
# from an earlier install is not evidence that systemd is running here. A
# DESTDIR teardown deletes the staged unit file but never calls systemctl,
# because a staged tree is not the running system.
# ---------------------------------------------------------------------------

use_systemd=0
remove_unit=1
if [ "$no_systemd" -eq 1 ]; then
	remove_unit=0
	say "--no-systemd: systemd is not being touched and the unit file is left in place; only the installed files are removed"
elif [ -z "$DESTDIR" ]; then
	command -v systemctl >/dev/null 2>&1 ||
		die 1 "systemctl was not found, so this host has no systemd to stop and disable $UNIT_NAME with: re-run with --no-systemd to remove the installed files alone"
	# A container carries the systemctl binary without a booted systemd behind
	# it: is-system-running answers 'offline' there and answers nothing at all
	# when it cannot reach the manager. Either way every stop, disable and
	# daemon-reload would fail with its own error instead of naming the one
	# thing the operator has to know.
	running=$(systemctl is-system-running 2>/dev/null || true)
	case "$running" in
	offline | '') die 1 "systemd is not running on this host (systemctl is-system-running reports '${running:-nothing}'), so $UNIT_NAME cannot be stopped or disabled here: re-run with --no-systemd to remove the installed files alone" ;;
	esac
	use_systemd=1
fi

# ---------------------------------------------------------------------------
# Unit and binary
# ---------------------------------------------------------------------------

if [ "$use_systemd" -eq 1 ]; then
	# Stop before disable: disabling a unit that is still running only removes
	# its boot-time link, so the agent would keep running until the next reboot,
	# and leaving it enabled after a stop would start the agent again at that
	# reboot. Neither half is optional, so neither order is a shortcut.
	if systemctl is-active --quiet "$UNIT_NAME" 2>/dev/null; then
		systemctl stop "$UNIT_NAME" ||
			die 1 "systemctl could not stop $UNIT_NAME, so the agent may still be running: nothing else was removed"
		say "stopped $UNIT_NAME"
	else
		say "$UNIT_NAME is not present as a running service (nothing to stop)"
	fi
	if systemctl is-enabled --quiet "$UNIT_NAME" 2>/dev/null; then
		systemctl disable "$UNIT_NAME" ||
			die 1 "systemctl could not disable $UNIT_NAME, so it would start the agent again at the next boot: nothing else was removed"
		say "disabled $UNIT_NAME"
	else
		say "$UNIT_NAME is not present as an enabled service (nothing to disable)"
	fi
fi

if [ "$remove_unit" -eq 1 ]; then
	if [ -e "$UNIT_PATH" ]; then
		rm -f "$UNIT_PATH" || die 1 "could not remove the unit file $UNIT_PATH"
		say "removed the unit file $UNIT_PATH"
	else
		say "the unit file $UNIT_PATH is not present"
	fi
fi

if [ "$use_systemd" -eq 1 ]; then
	systemctl daemon-reload ||
		die 1 "systemctl daemon-reload failed after the unit file was removed, so the manager still holds the removed unit's definition"
	# reset-failed clears a 'failed' entry the unit can leave behind, which would
	# otherwise outlive the installation; it is tolerated because a unit that was
	# never loaded has nothing to reset and the removal is complete either way.
	systemctl reset-failed "$UNIT_NAME" 2>/dev/null || true
	say "reloaded the systemd manager configuration and cleared any failed state for $UNIT_NAME"
fi

if [ -e "$BIN_PATH" ]; then
	rm -f "$BIN_PATH" || die 1 "could not remove the binary $BIN_PATH"
	say "removed the binary $BIN_PATH"
else
	say "the binary $BIN_PATH is not present"
fi

# ---------------------------------------------------------------------------
# Configuration, token, state and account (--purge only)
# ---------------------------------------------------------------------------

if [ "$purge" -eq 1 ]; then
	# --purge destroys the host's enrolment and the history it has not shipped:
	# the token, agent.yaml, the spool of reports the control plane never
	# received, the persisted sequence, the tailer positions.json and
	# config.effective.json. Nothing on the host can rebuild them.
	if [ -e "$ETC_DIR" ]; then
		rm -rf "$ETC_DIR" || die 1 "could not remove $ETC_DIR"
		say "removed $ETC_DIR, including agent.yaml and the 0600 agent token"
	else
		say "$ETC_DIR is not present"
	fi
	if [ -e "$STATE_DIR" ]; then
		rm -rf "$STATE_DIR" || die 1 "could not remove the state directory $STATE_DIR"
		say "removed the state directory $STATE_DIR: the spool, the persisted sequence, positions.json and config.effective.json are gone"
	else
		say "the state directory $STATE_DIR is not present"
	fi

	if [ -z "$DESTDIR" ]; then
		if user_exists fleetview; then
			userdel fleetview ||
				die 1 "userdel fleetview failed, so the account was left in place: remove it with 'userdel fleetview' once nothing runs as it"
			say "removed the fleetview system account"
		else
			say "the fleetview system account is not present"
		fi
		if group_exists fleetview; then
			groupdel fleetview ||
				die 1 "groupdel fleetview failed, so the group was left in place: remove it with 'groupdel fleetview' once it has no members"
			say "removed the fleetview system group"
		else
			say "the fleetview system group is not present"
		fi
	fi
else
	# The configuration and the token stay together. Deleting the token while
	# keeping agent.yaml would leave the agent pointed at a credential file that
	# is not there, and keeping both is what lets a later install.sh resume this
	# host's enrolment instead of needing a new host record.
	say "kept $ETC_DIR (agent.yaml and the 0600 agent token) and the state directory $STATE_DIR (the spool, the persisted sequence, positions.json and config.effective.json)"
	say "run 'uninstall.sh --purge' to remove the configuration, the token, the state directory and the fleetview account as well"
	if [ -z "$DESTDIR" ]; then
		# The account's docker group membership is the host's grant of container
		# access; it is reported rather than stripped, because taking the grant
		# away is a --purge decision the operator has not made yet.
		say "kept the fleetview system account and its docker group membership until then"
	fi
fi

# The token is the host's only credential. A copy of it left on disk, in a backup
# or in the spool still authenticates until the control plane refuses it, so
# revoking it there is the one step this host cannot do on the operator's behalf.
say "revoke or rotate this host's agent token in the dashboard (POST /hosts/{id}/token): a token deleted from this host only stops working once it is revoked"
