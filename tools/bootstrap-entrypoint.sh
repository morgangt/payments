#!/bin/bash
# Entrypoint of the `bootstrap` image (spec §8.1, §8.2).
#
# The secrets directory is a bind mount (.secrets/ or .secrets-test/). When it does not exist
# yet, Docker creates it as root:root 0755, and the generator, which runs unprivileged, could
# not write to it. Started as root, this script hands such a fresh directory to the app user,
# then drops to that user and runs tools/bootstrap.py. A directory that already belongs to the
# app user is left alone; one owned by anybody else is refused rather than taken over. Needs
# only CAP_CHOWN, CAP_SETUID and CAP_SETGID; nothing runs as root after the switch.
#
# The directory gets mode 0755, the files stay 0600 (only uid 10001 reads them). File names
# are not secret, and `docker build` without BuildKit lists every directory of the context,
# .dockerignore'd ones included: with 0700 it fails on "can't stat .secrets".
set -euo pipefail

readonly APP_UID=10001
readonly APP_GID=10001
readonly SECRETS_DIR="${SECRETS_DIR:-/secrets}"
readonly GENERATOR=/opt/bootstrap/bootstrap.py

fail() {
    printf 'bootstrap: error: %s\n' "$*" >&2
    exit 1
}

if [[ "$(id -u)" != 0 ]]; then
    exec python "$GENERATOR" "$@"
fi

[[ -d "$SECRETS_DIR" && ! -L "$SECRETS_DIR" ]] || fail "$SECRETS_DIR is not a directory"

owner="$(stat -c '%u:%g' -- "$SECRETS_DIR")"
case "$owner" in
    "$APP_UID:$APP_GID") ;;
    0:*)
        # Freshly created by Docker for the bind mount: hand it over (see the header for 0755).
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
