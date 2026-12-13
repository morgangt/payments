#!/bin/bash
# Entrypoint wrapper of the compose RabbitMQ (spec §7.3, §8.1, §8.2, plan task 1.5).
#
# Renders the definitions template with the password hashes of the accounts and hands over to
# the image's own entrypoint. The passwords come from /run/secrets; neither they nor their
# hashes are in the image, the compose files or the environment of the broker, and the
# rendered file lives in a tmpfs (0600). The hash is RabbitMQ's
# rabbit_password_hashing_sha256: base64(salt || sha256(salt || password)) with a random
# 4-byte salt, so the plaintext never reaches the broker at all.
#
#   AMQP_DEFINITIONS_TEMPLATE  template to render (default: the mounted one)
#   AMQP_DEFINITIONS_DIR       tmpfs for the rendered file (default /run/rabbitmq-init)
#   AMQP_TEST_USER=true        the template also has the test account (amqp_test_password),
#                              and queues publish their counters every 250 ms instead of 5 s:
#                              the integration suites read queue depths through the
#                              management API (tests/integration/rabbit_support.py)
#   SECRETS_DIR                where the secret files are (default /run/secrets)
set -euo pipefail

readonly SECRETS="${SECRETS_DIR:-/run/secrets}"
readonly TEMPLATE="${AMQP_DEFINITIONS_TEMPLATE:-/etc/rabbitmq/payments/definitions.json}"
readonly OUTPUT_DIR="${AMQP_DEFINITIONS_DIR:-/run/rabbitmq-init}"
readonly OUTPUT="$OUTPUT_DIR/definitions.json"

fail() {
    printf 'rabbitmq-init: error: %s\n' "$*" >&2
    exit 1
}

# Same rules as tools/init-db.sh: trailing whitespace stripped, 64 hex characters required.
read_secret() {
    local name="$1" path="$SECRETS/$1" value
    [[ -f "$path" && -r "$path" ]] || fail "secret $name is missing or unreadable"
    value="$(<"$path")"
    value="${value%"${value##*[![:space:]]}"}"
    [[ "$value" =~ ^[0-9a-fA-F]{64}$ ]] || fail "secret $name is malformed: expected 64 hex characters"
    printf '%s' "$value"
}

# "0a1b..." -> the raw bytes on stdout.
hex_to_bytes() {
    local hex="$1" escaped=""
    while [[ -n "$hex" ]]; do
        escaped+="\\x${hex:0:2}"
        hex="${hex:2}"
    done
    printf '%b' "$escaped"
}

hash_password() {
    local password="$1" salt digest
    salt="$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
    [[ "$salt" =~ ^[0-9a-f]{8}$ ]] || fail "could not read a salt from /dev/urandom"
    digest="$({ hex_to_bytes "$salt"; printf '%s' "$password"; } | sha256sum | cut -d' ' -f1)"
    hex_to_bytes "$salt$digest" | base64 -w0
}

[[ -f "$TEMPLATE" ]] || fail "definitions template $TEMPLATE is missing"
[[ -d "$OUTPUT_DIR" && -w "$OUTPUT_DIR" ]] || fail "$OUTPUT_DIR must be a writable tmpfs"

# Plain assignments only: `set -e` ignores a failing $(...) nested in the arguments of another
# command, which would hash an empty password instead of stopping.
password="$(read_secret amqp_password)"
amqp_hash="$(hash_password "$password")"
substitutions=(-e "s|@AMQP_PASSWORD_HASH@|$amqp_hash|")
case "${AMQP_TEST_USER:-false}" in
    true)
        password="$(read_secret amqp_test_password)"
        test_hash="$(hash_password "$password")"
        substitutions+=(-e "s|@AMQP_TEST_PASSWORD_HASH@|$test_hash|")
        export RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS="${RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS:-} -rabbit collect_statistics_interval 250"
        ;;
    false) ;;
    *) fail "AMQP_TEST_USER must be true or false" ;;
esac
unset password

umask 077
sed "${substitutions[@]}" -- "$TEMPLATE" > "$OUTPUT.tmp"
if grep -q '@AMQP_[A-Z_]*_HASH@' "$OUTPUT.tmp"; then
    rm -f -- "$OUTPUT.tmp"
    fail "the template still has a placeholder: check AMQP_TEST_USER against the template"
fi
mv -f -- "$OUTPUT.tmp" "$OUTPUT"

exec docker-entrypoint.sh "$@"
