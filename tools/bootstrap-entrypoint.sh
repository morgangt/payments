#!/bin/bash
# Entrypoint of the `bootstrap` image (spec §8.1, §8.2).
#
# The secrets directory is a bind mount (.secrets/ or .secrets-test/). When it does not exist
# yet, Docker creates it as root:root 0755, and the generator, which runs unprivileged, could
# not write to it. Started as root, this script hands such a fresh (empty) directory to the app
# user, then drops to that user and runs tools/bootstrap.py. A directory that already belongs
# to the app user is left alone; one owned by anybody else, or one of root with contents, is
# refused rather than taken over. Needs
# only CAP_CHOWN, CAP_SETUID and CAP_SETGID; nothing runs as root after the switch.
#
# The directory gets mode 0755, the files stay 0600 (only uid 10001 reads them). File names
# are not secret, and `docker build` without BuildKit lists every directory of the context,
# .dockerignore'd ones included: with 0700 it fails on "can't stat .secrets".
#
# With ARTIFACTS_DIR (bootstrap-test: ./artifacts, the run directory compose.test.yaml mounts
# into `qa`), that directory is handed to the app user as well, mode 0755: only the containers
# write reports, the host reads them. A directory created by Docker or left empty (e.g. by
# `mkdir artifacts`) is taken over; one of the app user is kept with its contents (`qa check`
# refuses to start a run in a non-empty one); a non-empty one of anybody else is refused.
#
# What this script sees is the mount, not the host path: Docker resolves a host-side symlink
# (./.secrets -> elsewhere) before it mounts, so here it is a plain directory, the symlink's
# target. The host refuses a symlinked ./.secrets, ./.secrets-test or ./artifacts before compose
# runs (README, "Запуск и остановка" and "Проверки и отчёты"; tools/stack_check.sh), and this
# script refuses one on its own as well, before it takes anything over:
#   - the source of each bind mount, the root of its entry in /proc/self/mountinfo (field 4),
#     must end in the host name compose mounts: SECRETS_HOST_NAME (.secrets or .secrets-test)
#     for the secrets directory, `artifacts` for the run directory. The prefix of that path
#     differs between Docker Engine, Docker Desktop and VMs (/host_mnt/..., a btrfs subvolume),
#     the last component does not; a symlink's target keeps its own name. No entry, or one that
#     cannot be read, is a refusal too;
#   - a directory of root is taken over only with a mode within 0755, as Docker creates it:
#     never a sticky, world- or group-writable one, nor one with setuid or setgid.
set -euo pipefail

readonly APP_UID=10001
readonly APP_GID=10001
readonly SECRETS_DIR="${SECRETS_DIR:-/secrets}"
readonly GENERATOR=/opt/bootstrap/bootstrap.py
readonly MOUNTINFO=/proc/self/mountinfo

fail() {
    printf 'bootstrap: error: %s\n' "$*" >&2
    exit 1
}

# Whether directory $1 has no entries. One this process cannot list (root here lacks
# CAP_DAC_READ_SEARCH) is an error, not an empty directory.
is_empty() {
    local entries
    entries="$(ls -A -- "$1")" || fail "cannot list $1"
    [[ -z "$entries" ]]
}

# Bind mount $1 must come from a host directory named $2 (see the header). Mount points in
# mountinfo escape space, tab, newline and backslash as \NNN; a name with one never matches.
check_mount_source() {
    local mounts line source="" fields
    mounts="$(cat "$MOUNTINFO")" || fail "cannot read $MOUNTINFO"
    while IFS= read -r line; do
        read -r -a fields <<<"$line"
        if ((${#fields[@]} >= 5)) && [[ "${fields[4]}" == "$1" ]]; then
            source="${fields[3]}" # the last entry for a mount point is the one on top
        fi
    done <<<"$mounts"
    [[ -n "$source" ]] || fail "$1 is not a mount point in $MOUNTINFO; refusing to touch it"
    [[ "${source##*/}" == "$2" ]] ||
        fail "$1 is mounted from $source, not from a directory named $2 (a symbolic link on" \
            "the host?); refusing to touch it"
}

# A directory of root ($2 its owner) is taken over only with a mode within 0755.
check_root_mode() {
    local mode
    [[ "$2" == 0:* ]] || return 0
    mode="$(stat -c '%a' -- "$1")"
    [[ "$mode" =~ ^[0-7]{1,4}$ ]] || fail "cannot read the mode of $1"
    ((!(8#$mode & ~8#755))) ||
        fail "$1 belongs to root with mode $mode (sticky, group- or world-writable, setuid or" \
            "setgid): not a directory Docker created; refusing to take it over"
}

if [[ "$(id -u)" != 0 ]]; then
    exec python "$GENERATOR" "$@"
fi

[[ -d "$SECRETS_DIR" && ! -L "$SECRETS_DIR" ]] || fail "$SECRETS_DIR is not a directory"
[[ "${SECRETS_HOST_NAME:-}" == .secrets || "${SECRETS_HOST_NAME:-}" == .secrets-test ]] ||
    fail "SECRETS_HOST_NAME must be .secrets or .secrets-test"
check_mount_source "$SECRETS_DIR" "$SECRETS_HOST_NAME"

if [[ -n "${ARTIFACTS_DIR:-}" ]]; then
    [[ -d "$ARTIFACTS_DIR" && ! -L "$ARTIFACTS_DIR" ]] || fail "$ARTIFACTS_DIR is not a directory"
    check_mount_source "$ARTIFACTS_DIR" artifacts
    owner="$(stat -c '%u:%g' -- "$ARTIFACTS_DIR")"
    if [[ "$owner" != "$APP_UID:$APP_GID" ]]; then
        check_root_mode "$ARTIFACTS_DIR" "$owner"
        is_empty "$ARTIFACTS_DIR" ||
            fail "$ARTIFACTS_DIR belongs to uid:gid $owner and is not empty; empty or remove" \
                "the host directory, a run starts with an empty one"
        chown "$APP_UID:$APP_GID" -- "$ARTIFACTS_DIR"
        # As the new owner: root without CAP_FOWNER may not chmod a directory of the host user.
        setpriv --reuid="$APP_UID" --regid="$APP_GID" --clear-groups --inh-caps=-all \
            -- chmod 0755 -- "$ARTIFACTS_DIR"
    fi
fi

owner="$(stat -c '%u:%g' -- "$SECRETS_DIR")"
case "$owner" in
    "$APP_UID:$APP_GID") ;;
    0:*)
        # Freshly created by Docker for the bind mount, so empty: hand it over (see the header
        # for 0755). A root directory with contents is something else (a host path the mount
        # reached through a symlink, a copy made with sudo) and is not taken over.
        check_root_mode "$SECRETS_DIR" "$owner"
        is_empty "$SECRETS_DIR" ||
            fail "$SECRETS_DIR belongs to uid:gid $owner and is not empty; remove the host" \
                "directory so it is created afresh, or chown it to $APP_UID:$APP_GID"
        chmod 0755 -- "$SECRETS_DIR"
        chown "$APP_UID:$APP_GID" -- "$SECRETS_DIR"
        ;;
    *)
        fail "$SECRETS_DIR belongs to uid:gid $owner, expected $APP_UID:$APP_GID;" \
            "remove the host directory so it is created afresh, or chown it to $APP_UID:$APP_GID"
        ;;
esac

exec setpriv --reuid="$APP_UID" --regid="$APP_GID" --clear-groups --inh-caps=-all \
    -- python "$GENERATOR" "$@"
