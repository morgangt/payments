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
# (./artifacts -> elsewhere) before it mounts, so here it is a plain directory, the symlink's
# target, and would be taken over like any other. The -L tests below only refuse a link inside
# the container; refusing a symlinked ./.secrets, ./artifacts or ./.secrets-test is the host's
# step before compose runs (README, "Запуск и остановка" and "Проверки и отчёты").
set -euo pipefail

readonly APP_UID=10001
readonly APP_GID=10001
readonly SECRETS_DIR="${SECRETS_DIR:-/secrets}"
readonly GENERATOR=/opt/bootstrap/bootstrap.py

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

if [[ "$(id -u)" != 0 ]]; then
    exec python "$GENERATOR" "$@"
fi

[[ -d "$SECRETS_DIR" && ! -L "$SECRETS_DIR" ]] || fail "$SECRETS_DIR is not a directory"

if [[ -n "${ARTIFACTS_DIR:-}" ]]; then
    [[ -d "$ARTIFACTS_DIR" && ! -L "$ARTIFACTS_DIR" ]] || fail "$ARTIFACTS_DIR is not a directory"
    owner="$(stat -c '%u:%g' -- "$ARTIFACTS_DIR")"
    if [[ "$owner" != "$APP_UID:$APP_GID" ]]; then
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
