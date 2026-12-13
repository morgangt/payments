#!/bin/bash
# Clean-clone check: README.md followed literally on a fresh clone (spec §10, implementation
# plan 7.5; test plan OPS-01, OPS-02, QA-06).
#
#   tools/clean_clone_check.sh [--results DIR] [SOURCE [REF]]   # default: this repo at HEAD
#   tools/clean_clone_check.sh --print-blocks [README]
#   tools/clean_clone_check.sh --record-result DIR passed|failed
#   tools/clean_clone_check.sh --scan-secrets [--container] ROOT LOG
#
# SOURCE is a path or URL that `git clone` accepts, REF a branch, tag or commit (a branch of a
# local SOURCE is found as origin/REF). Only committed content is checked: the clone has no
# .secrets/, .env, artifacts/ or caches of the working copy.
#
# README marks the blocks to run with an HTML comment on the line right before a ```bash fence:
#   <!-- clean-clone -->               a failing command stops the run (bash -e);
#   <!-- clean-clone: keep-going -->   a failing command is recorded and the block goes on,
#                                      so every report is still produced (like `qa all`).
# The blocks run in README order in one bash process (variables carry over), from the clone's
# root, with a minimal environment: PATH, HOME, DOCKER_* of the caller, and
#   COMPOSE_PROJECT_NAME  cc-<id>      the demo and bootstrap projects
#   QA_PROJECT            cc-<id>-qa   the QA project (README defaults it to payments-qa)
#   IMAGE_TAG             cc-<id>      image tags of their own
#   API_PORT              a free loopback port
# so nothing touches the stacks, volumes or images of a working copy on the same daemon.
# `--print-blocks` prints what would run, without Docker, and exits.
#
# QA-06 in the case report. With `--results DIR` (a run directory of `qa`, e.g. artifacts/ of
# the working copy) the verdict is also written as a case result of QA-06 in the format of
# tests/plugins/cases.py: DIR/cases/clean-clone-<pid>.json, nodeid
# `tools/clean_clone_check.sh::readme_on_a_clean_clone`, tagged with the run_id of
# DIR/qa-run.json (or $QA_RUN_ID, or "local", when DIR has no manifest; a $QA_RUN_ID that
# differs from the manifest is refused). A later `qa coverage-gate` merges it into cases.json.
# `--record-result` writes only that file (used by the check itself and by the unit tests).
#
# Then it checks what README promises: the payment created by the README (PAYMENT_ID) is
# final and its event delivered; the webhook mock recorded that event exactly once and
# rejected no call for a bad signature (it records only calls with a valid signature, §7.1);
# the QA reports exist in artifacts/; no value of .secrets*/ appears in artifacts/ or in the
# log (QA-06 "без секретов"; read by a uid 10001 container without network, from read-only
# mounts, and only the file names of hits are reported). The scan passes only if it ran, both
# targets (ROOT/artifacts/ and LOG) exist and were read completely, every entry under
# .secrets*/ was read as a usable value and there was at least one: a scan that read nothing
# has checked nothing. It does not run when ROOT contains ":" (docker run -v cannot mount it),
# when the Dockerfile has no `ARG PYTHON_IMAGE` (the image it runs in) or when `docker run`
# fails. A value is the whole file with trailing whitespace stripped, as the services read it:
# a file of whitespace only is empty, and a non-empty line after the first one (also after an
# empty first line) makes it multi-line; both fail, as does an entry that is not a regular
# file (see SCAN_SECRETS). `--scan-secrets --container ROOT LOG` runs the same container scan
# on ROOT; `--scan-secrets ROOT LOG` runs it with the host user's permissions, which after
# bootstrap (.secrets*/ are 0755, the files in them 0600 of uid 10001) read no secret and so
# fail. Both exit 1 on a hit or on any of the problems above. The webhook mock and the database are read
# from inside their containers (python -m payments.tools.diag, python -m webhook_mock.cli): no
# Python is needed on the host. Secrets are never printed, nor passed in an argument or the
# environment of a process (the host's /proc/*/cmdline shows those).
#
# Teardown always runs (also on failure or Ctrl-C), unless CLEAN_CLONE_KEEP=1: `down -v` of
# every project, removal of the images built under IMAGE_TAG and of the projects' untagged
# images, then the files of uid 10001 (secrets, reports) are deleted through a container and
# the temporary directory is removed. The log stays in $CLEAN_CLONE_LOG (default: a file in
# the system temp directory, named at the end).
#
# Exit codes: 0 — every block and check passed; 1 — something failed (listed at the end);
# 2 — bad usage or the README has no valid marked block.
set -euo pipefail

readonly SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly MARK_STRICT='<!-- clean-clone -->'
readonly MARK_KEEP_GOING='<!-- clean-clone: keep-going -->'
readonly DEADLINE_SECONDS="${CLEAN_CLONE_DEADLINE:-120}"
# Reports `qa` leaves in artifacts/ after the README's QA block (test plan §9.4).
readonly REPORTS=(qa-run.json qa-summary.json junit/unit.xml cases.json coverage-gate.json)
readonly CASE_ID=QA-06
readonly CASE_NODE='tools/clean_clone_check.sh::readme_on_a_clean_clone'
readonly RUN_ID_RE='^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'

usage() {
    sed -n '2,/^set -euo pipefail$/{/^#/p}' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
    exit 2
}

# extract_blocks README: the runnable script made of the marked blocks, one `cc_block N MODE
# LINE` header before each block and `cc_block_end` after it. Fails (exit 3) on a marker that
# is not followed by a ```bash fence, on an unterminated block and when nothing is marked.
extract_blocks() {
    awk -v strict="$MARK_STRICT" -v keep="$MARK_KEEP_GOING" '
        function fail(msg) { printf "%s:%d: %s\n", FILENAME, FNR, msg > "/dev/stderr"; bad = 1; exit 3 }
        inblock && /^```[[:space:]]*$/ { inblock = 0; print "cc_block_end"; next }
        inblock { print; next }
        armed && $0 == "```bash" { inblock = 1; armed = 0; n++; print "cc_block " n " " mode " " FNR; next }
        armed { fail("a clean-clone marker must be followed by a ```bash fence") }
        $0 == strict { armed = 1; mode = "strict"; next }
        $0 == keep { armed = 1; mode = "keep-going"; next }
        /^[[:space:]]*<!-- *clean-clone.*-->[[:space:]]*$/ { fail("unknown clean-clone marker: " $0) }
        END {
            if (bad) exit 3
            if (inblock) { printf "%s: unterminated clean-clone block\n", FILENAME > "/dev/stderr"; exit 3 }
            if (armed) { printf "%s: clean-clone marker at the end of the file\n", FILENAME > "/dev/stderr"; exit 3 }
            if (n == 0) { printf "%s: no clean-clone block\n", FILENAME > "/dev/stderr"; exit 3 }
        }
    ' "$1"
}

# record_result DIR OUTCOME: the QA-06 partial for cases_report (see the header).
record_result() {
    local dir="$1" outcome="$2" run_id="${QA_RUN_ID:-}" file
    [[ "$outcome" == passed || "$outcome" == failed ]] || {
        printf 'clean-clone: outcome must be passed or failed\n' >&2
        return 2
    }
    [[ -d "$dir" ]] || {
        printf 'clean-clone: %s is not a directory\n' "$dir" >&2
        return 2
    }
    local manifest=""
    if [[ -s "$dir/qa-run.json" ]]; then
        manifest="$(tr -d '\n' <"$dir/qa-run.json" |
            sed -n 's/.*"run_id"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p')"
    fi
    # The manifest names the run the reports belong to; another QA_RUN_ID would split it.
    if [[ -n "$manifest" ]]; then
        [[ -z "$run_id" || "$run_id" == "$manifest" ]] || {
            printf 'clean-clone: QA_RUN_ID differs from the run_id of %s\n' "$dir/qa-run.json" >&2
            return 2
        }
        run_id="$manifest"
    fi
    run_id="${run_id:-local}"
    [[ "$run_id" =~ $RUN_ID_RE ]] || {
        printf 'clean-clone: invalid run ID\n' >&2
        return 2
    }
    local name="clean-clone-$$.json" json base
    file="$dir/cases/$name"
    json="$(printf '{"run_id": "%s", "results": [{"nodeid": "%s", "cases": ["%s"], "outcome": "%s"}]}' \
        "$run_id" "$CASE_NODE" "$CASE_ID" "$outcome")"
    if ! { mkdir -p "$dir/cases" && printf '%s\n' "$json" >"$file"; } 2>/dev/null; then
        # A run directory of `qa` belongs to uid 10001: write as that uid from a container.
        base="$(sed -n 's/^ARG PYTHON_IMAGE=//p' "$SELF_DIR/../Dockerfile" | head -n 1)"
        printf '%s\n' "$json" | docker run --rm -i --network none --user 10001:10001 \
            --cap-drop ALL --security-opt no-new-privileges:true -v "$dir:/run-dir" \
            --entrypoint sh "$base" -c 'mkdir -p /run-dir/cases && cat >"/run-dir/cases/$1"' \
            sh "$name" || {
            printf 'clean-clone: cannot write %s\n' "$file" >&2
            return 1
        }
    fi
    printf 'clean-clone: %s %s recorded in %s (run %s)\n' "$CASE_ID" "$outcome" "$file" "$run_id" >&2
}

# SCAN_SECRETS (sh, args ROOT LOG, absolute paths): the value of every file under
# ROOT/.secrets*/ searched as a fixed string in ROOT/artifacts/ and LOG. Hidden and nested
# files count too (a leftover .NAME.*.partial of bootstrap holds a secret as well). A value is
# the whole file without trailing whitespace, as the readers take it (settings.read_secret,
# §8.2); an empty file and one with more than one line left (no secret has one) are unusable,
# and so is anything under .secrets*/ that is not a regular file (a symlink is not followed).
# grep -r does not follow symlinks inside artifacts/ either: one could lead back to the secrets
# or out of the tree. Prints the files that contain a value, never the value itself, and a
# tagged line per finding: "read: FILE" for every value searched, "missing: TARGET",
# "unreadable: PATH", "empty: FILE", "multi-line: FILE" and "not-a-file: PATH". The value
# reaches grep through a pipe as the only line of its pattern file (an empty pattern would
# match everything), never as an argument; the shell holds it in no variable either.
readonly SCAN_SECRETS='
root=$1 log=$2
value() {
    awk "{ sub(/[[:space:]]+\$/, \"\"); line[NR] = \$0; if (\$0 != \"\") last = NR }
        END { if (last == 1) print line[1]; else exit (last ? 4 : 3) }" "$1" 2>/dev/null
}
for target in "$root/artifacts" "$log"; do
    [ -e "$target" ] || echo "missing: $target"
done
for dir in "$root/.secrets" "$root/.secrets-test"; do
    [ -e "$dir" ] || continue
    if [ ! -d "$dir" ] || [ ! -r "$dir" ] || [ ! -x "$dir" ] || ! find "$dir" >/dev/null 2>&1; then
        echo "unreadable: $dir"
        continue
    fi
    find "$dir" -mindepth 1 ! -type d | while IFS= read -r secret; do
        if [ -L "$secret" ] || [ ! -f "$secret" ]; then
            echo "not-a-file: $secret"
            continue
        fi
        value "$secret" >/dev/null
        case $? in
            0) echo "read: $secret" ;;
            3) echo "empty: $secret" && continue ;;
            4) echo "multi-line: $secret" && continue ;;
            *) echo "unreadable: $secret" && continue ;;
        esac
        for target in "$root/artifacts" "$log"; do
            [ -e "$target" ] || continue
            value "$secret" | grep -rlF -f - -- "$target" 2>/dev/null
            [ $? -le 1 ] || echo "unreadable: $target"
        done
    done
done | sort -u
'

# scan_findings ROOT LOG [SEEN_ROOT SEEN_LOG] < SCAN OUTPUT: what is wrong, one message per
# line (nothing when the scan passed); status 1 on a hit, on any other finding but "read" and
# when no secret value was read at all. SEEN_ROOT and SEEN_LOG are ROOT and LOG as the scan saw
# them.
scan_findings() {
    local root="$1" log="$2" seen_root="${3:-$1}" seen_log="${4:-$2}" line tag path
    local values=0 bad=0
    while IFS= read -r line; do
        [[ -n "$line" ]] || continue
        case "$line" in
            read:\ * | missing:\ * | unreadable:\ * | empty:\ * | multi-line:\ * | not-a-file:\ *)
                tag="${line%%: *}"
                path="${line#*: }"
                ;;
            *)
                tag=hit
                path="$line"
                ;;
        esac
        if [[ "$path" == "$seen_log" ]]; then
            path="$log"
        elif [[ "$path" == "$seen_root"/* ]]; then
            path="$root${path#"$seen_root"}"
        fi
        case "$tag" in
            read)
                values=$((values + 1))
                continue
                ;;
            missing) printf 'secret scan target is missing: %s\n' "$path" ;;
            unreadable) printf 'secret scan could not read %s\n' "$path" ;;
            empty) printf 'secret file is empty: %s\n' "$path" ;;
            multi-line) printf 'unexpected multi-line secret: %s\n' "$path" ;;
            not-a-file) printf 'not a regular secret file: %s\n' "$path" ;;
            *) printf 'secret value found in %s\n' "$path" ;;
        esac
        bad=1
    done
    if [[ $values -eq 0 ]]; then
        printf 'secret scan read no secret value in %s/.secrets*/: nothing was checked\n' "$root"
        bad=1
    fi
    return "$bad"
}

# scan_secrets_host ROOT LOG: the scan with the host user's permissions (the unit tests use it).
scan_secrets_host() {
    local out
    out="$(sh -c "$SCAN_SECRETS" sh "$1" "$2")"
    scan_findings "$1" "$2" <<<"$out" >&2
}

# scan_secrets_container ROOT LOG DOCKERFILE: the scan as uid 10001, the owner of secrets and
# reports after bootstrap, in a throw-away container of DOCKERFILE's base image without network
# or capabilities, on a read-only mount of ROOT (an absolute path); LOG, a file of the host
# user, comes in on stdin (a missing or unreadable LOG is reported, and the rest still
# scanned). Messages as scan_findings; status 1 also when the scan did not run.
scan_secrets_container() {
    local root="$1" log="$2" input="$2" note="" base out
    if [[ "$root" == *:* ]]; then
        printf 'secret scan did not run: %s contains ":", which docker run -v cannot mount\n' "$root"
        return 1
    fi
    base="$(sed -n 's/^ARG PYTHON_IMAGE=//p' "$3" 2>/dev/null | head -n 1)"
    if [[ -z "$base" ]]; then
        printf 'secret scan did not run: no ARG PYTHON_IMAGE in %s\n' "$3"
        return 1
    fi
    if [[ ! -e "$log" ]]; then
        note="missing: $log"
        input=/dev/null
    elif [[ ! -f "$log" || ! -r "$log" ]]; then
        note="unreadable: $log"
        input=/dev/null
    fi
    if ! out="$(docker run --rm --network none --user 10001:10001 --cap-drop ALL \
        --security-opt no-new-privileges:true -i -v "$root:/clone:ro" --entrypoint sh "$base" \
        -c 'cat >/tmp/cc-log || exit 1'"$SCAN_SECRETS" sh /clone /tmp/cc-log <"$input")"; then
        printf 'secret scan did not run (docker run failed)\n'
        return 1
    fi
    scan_findings "$root" "$log" /clone /tmp/cc-log <<<"$out"$'\n'"$note"
}

if [[ "${1:-}" == "--print-blocks" ]]; then
    extract_blocks "${2:-$SELF_DIR/../README.md}" || exit 2
    exit 0
fi
if [[ "${1:-}" == "--record-result" ]]; then
    [[ $# -eq 3 ]] || usage
    record_result "$2" "$3"
    exit $?
fi
if [[ "${1:-}" == "--scan-secrets" ]]; then
    shift
    container=0
    if [[ "${1:-}" == "--container" ]]; then
        container=1
        shift
    fi
    [[ $# -eq 2 && -d "$1" ]] || usage
    # Absolute paths in the findings, so none can pass for a tagged line of the scan.
    root="$(cd "$1" && pwd)"
    log="$2"
    [[ "$log" == /* ]] || log="$PWD/$log"
    if [[ $container -eq 1 ]]; then
        scan_secrets_container "$root" "$log" "$SELF_DIR/../Dockerfile" >&2
    else
        scan_secrets_host "$root" "$log"
    fi
    exit $?
fi
[[ "${1:-}" == -h || "${1:-}" == --help ]] && usage
RESULTS=""
if [[ "${1:-}" == "--results" ]]; then
    [[ $# -ge 2 && -d "$2" ]] || usage
    RESULTS="$(cd "$2" && pwd)"
    shift 2
fi
[[ $# -le 2 ]] || usage

SOURCE="${1:-$(cd "$SELF_DIR/.." && pwd)}"
REF="${2:-}"
if [[ -z "$REF" && -d "$SOURCE" ]]; then
    REF="$(git -C "$SOURCE" rev-parse HEAD)"
fi

readonly ID="$(date +%s | tail -c 5)$RANDOM"
readonly PROJECT="cc-$ID"
readonly QA="cc-$ID-qa"
readonly TAG="cc-$ID"
PORT=""

say() { printf 'clean-clone: %s\n' "$*" | tee -a "$LOG" >&2; }
problem() {
    printf '%s\n' "$*" >>"$FAILURES"
    say "FAIL $*"
}

free_port() {
    local port _
    for _ in $(seq 1 50); do
        port=$((20000 + RANDOM % 20000))
        if ! (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
            echo "$port"
            return 0
        fi
    done
    return 1
}

# The project's environment for docker compose calls of this script (not of the README).
compose() { (cd "$CLONE" && env COMPOSE_PROJECT_NAME="$PROJECT" IMAGE_TAG="$TAG" API_PORT="$PORT" docker compose "$@"); }
qa_compose() { (cd "$CLONE" && env IMAGE_TAG="$TAG" docker compose -p "$QA" -f compose.test.yaml "$@"); }

teardown() {
    local code=$?
    set +e
    trap - EXIT INT TERM
    if [[ "${CLEAN_CLONE_KEEP:-0}" == 1 ]]; then
        say "CLEAN_CLONE_KEEP=1: projects $PROJECT and $QA, images :$TAG and $CLONE are left"
        exit "$code"
    fi
    say "teardown"
    if [[ -f "$CLONE/compose.yaml" ]]; then
        {
            compose --profile demo --profile qa down -v --remove-orphans --rmi local --timeout 30
            qa_compose down -v --remove-orphans --rmi local --timeout 30
            (cd "$CLONE" && env COMPOSE_PROJECT_NAME="$PROJECT" docker compose \
                -f compose.bootstrap.yaml down -v --remove-orphans --rmi local)
        } >>"$LOG" 2>&1
    fi
    docker image rm "payments-runtime:$TAG" "payments-mock:$TAG" "payments-qa:$TAG" \
        >>"$LOG" 2>&1
    # One call per project: label filters of one `docker ps` are ANDed.
    local project leftover
    for project in "$PROJECT" "$QA"; do
        leftover="$(docker ps -aq --filter "label=com.docker.compose.project=$project")"
        [[ -z "$leftover" ]] || docker rm -fv $leftover >>"$LOG" 2>&1
    done
    # Secrets and reports belong to uid 10001 (mode 0600 and 0644): the host user can delete
    # neither, so a throw-away container running as that uid empties the directories first.
    if [[ -d "$CLONE" ]]; then
        local base
        base="$(sed -n 's/^ARG PYTHON_IMAGE=//p' "$CLONE/Dockerfile" 2>/dev/null | head -n 1)"
        if [[ -n "$base" ]]; then
            docker run --rm --network none --user 10001:10001 --cap-drop ALL \
                --security-opt no-new-privileges:true -v "$CLONE:/clone" --entrypoint find \
                "$base" /clone/.secrets /clone/.secrets-test /clone/artifacts -mindepth 1 -delete \
                >>"$LOG" 2>&1
        fi
    fi
    rm -rf "$WORK" 2>>"$LOG"
    if [[ -e "$WORK" ]]; then
        say "WARNING: could not delete $WORK completely (files of another uid?)"
        code=1
    fi
    local volumes
    volumes="$(docker volume ls -q --filter "label=com.docker.compose.project=$PROJECT")"
    volumes+=$'\n'"$(docker volume ls -q --filter "label=com.docker.compose.project=$QA")"
    volumes="$(printf '%s\n' "$volumes" | sed '/^$/d' | tr '\n' ' ')"
    if [[ -n "$volumes" ]]; then
        say "WARNING: volumes left: $volumes"
        code=1
    fi
    say "log: $LOG"
    exit "$code"
}

# The trap goes in right after the temporary directory exists, so no early exit leaks it.
WORK="$(mktemp -d "${TMPDIR:-/tmp}/clean-clone.XXXXXX")"
readonly WORK
readonly CLONE="$WORK/repo"
readonly LOG="${CLEAN_CLONE_LOG:-$WORK.log}"
readonly FAILURES="$WORK/failures"
readonly STATE="$WORK/state"
trap teardown EXIT
trap 'exit 130' INT TERM
: >"$LOG"
: >"$FAILURES"
PORT="$(free_port)" || {
    say "no free port"
    exit 2
}
readonly PORT

# --- 1. clone ----------------------------------------------------------------------------------
say "clone $SOURCE ${REF:+at $REF} into $CLONE"
git clone --quiet --no-hardlinks "$SOURCE" "$CLONE" >>"$LOG" 2>&1
if [[ -n "$REF" ]]; then
    commit="$(git -C "$CLONE" rev-parse --verify --quiet "origin/$REF^{commit}" ||
        git -C "$CLONE" rev-parse --verify --quiet "$REF^{commit}")" || {
        say "no such ref: $REF"
        exit 2
    }
    git -C "$CLONE" checkout --quiet --detach "$commit"
fi
say "commit $(git -C "$CLONE" rev-parse HEAD); projects $PROJECT, $QA; images :$TAG; API port $PORT"

# --- 2. the README blocks ------------------------------------------------------------------
runner="$WORK/runner.sh"
{
    cat <<'PRELUDE'
set -uo pipefail
cc_failed() { printf '%s\n' "block $CC_BLOCK: exit $2: $1" >>"$CC_FAILURES"; printf 'clean-clone: command failed (exit %s): %s\n' "$2" "$1" >&2; }
cc_block() {
    CC_BLOCK="$1 ($2, README.md:$3)"
    printf '\n== clean-clone: block %s\n' "$CC_BLOCK" >&2
    if [[ "$2" == keep-going ]]; then set +e; trap 'cc_failed "$BASH_COMMAND" "$?"' ERR; else trap - ERR; set -e; fi
}
cc_block_end() { trap - ERR; set -e; }
PRELUDE
    extract_blocks "$CLONE/README.md" || exit 2
    # What the checks below need from the README's shell.
    printf '%s\n' "printf '%s\n' \"\${PAYMENT_ID:-}\" >\"\$CC_STATE\""
} >"$runner"

say "run $(grep -c '^cc_block ' "$runner") README blocks (output in the log)"
set +e
(
    cd "$CLONE" &&
        env -i PATH="$PATH" HOME="$HOME" ${DOCKER_HOST:+DOCKER_HOST="$DOCKER_HOST"} \
            ${DOCKER_CONTEXT:+DOCKER_CONTEXT="$DOCKER_CONTEXT"} \
            ${DOCKER_CONFIG:+DOCKER_CONFIG="$DOCKER_CONFIG"} \
            COMPOSE_PROJECT_NAME="$PROJECT" QA_PROJECT="$QA" IMAGE_TAG="$TAG" API_PORT="$PORT" \
            CC_FAILURES="$FAILURES" CC_STATE="$STATE" \
            bash --noprofile --norc "$runner"
) >>"$LOG" 2>&1 </dev/null
status=$?
set -e
if [[ $status -ne 0 ]]; then
    problem "README blocks stopped with exit $status (see the log)"
fi

# --- 3. what the README promises -----------------------------------------------------------
payment_id="$(head -n 1 "$STATE" 2>/dev/null || true)"
if [[ $status -ne 0 ]]; then
    say "skip the result checks: the README run did not complete"
elif [[ -z "$payment_id" ]]; then
    problem "the README blocks did not set PAYMENT_ID"
else
    # Final status and delivered event, read by the diagnostics CLI in the consumer container.
    if event_id="$(compose exec -T consumer python - "$payment_id" "$DEADLINE_SECONDS" <<'PY' 2>>"$LOG"
import json
import subprocess
import sys
import time

payment_id, deadline = sys.argv[1], time.monotonic() + float(sys.argv[2])
while True:
    out = subprocess.run(
        [sys.executable, "-m", "payments.tools.diag", "--payment", payment_id, "--json"],
        capture_output=True, text=True, check=False,
    )
    payment = {}
    if out.stdout.strip():
        payment = json.loads(out.stdout)["payments"][0]["payment"]
    status, webhook = payment.get("status"), (payment.get("webhook") or {}).get("status")
    if status in ("succeeded", "failed") and webhook == "delivered":
        print(payment["event_id"])
        sys.stderr.write(f"payment {payment_id}: {status}, webhook {webhook}\n")
        sys.exit(0)
    if webhook == "dead_letter" or time.monotonic() > deadline:
        sys.stderr.write(f"payment {payment_id}: status {status}, webhook {webhook}\n")
        sys.exit(1)
    time.sleep(1)
PY
    )"; then
        say "ok   payment $payment_id is final, event $event_id delivered"
        # The mock records an event only after checking its signature over the raw body.
        if compose exec -T webhook-mock python - "$event_id" <<'PY' >>"$LOG" 2>&1; then
import json
import subprocess
import sys

def cli(*args: str) -> dict:
    out = subprocess.run(
        [sys.executable, "-m", "webhook_mock.cli", *args], capture_output=True, text=True, check=True
    )
    return json.loads(out.stdout)

event, stats = cli("event", sys.argv[1]), cli("stats")
print("event", event, "stats", stats)
assert event["calls"] >= 1 and event["effects"] == 1, "event not recorded exactly once"
assert "bad_signature" not in stats["rejected"], "a call had a bad signature"
PY
            say "ok   webhook mock recorded event $event_id once, no bad signature"
        else
            problem "webhook mock has no valid signed record of event $event_id"
        fi
    else
        problem "payment $payment_id did not reach a final status with a delivered event"
    fi
fi

missing=()
for report in "${REPORTS[@]}"; do
    [[ -s "$CLONE/artifacts/$report" ]] || missing+=("$report")
done
if [[ ${#missing[@]} -eq 0 ]]; then
    say "ok   reports in artifacts/: ${REPORTS[*]}"
else
    problem "reports missing in artifacts/: ${missing[*]}"
fi
if [[ -s "$CLONE/artifacts/qa-summary.json" ]]; then
    say "qa-summary.json: $(tr -d ' \n' <"$CLONE/artifacts/qa-summary.json" | grep -o '"status":"[a-z_]*"' | head -n 1)"
fi

# No secret value in the reports or the log (QA-06): secrets and reports belong to uid 10001,
# so the scan runs as that uid in a container.
if findings="$(scan_secrets_container "$CLONE" "$LOG" "$CLONE/Dockerfile" 2>>"$LOG")"; then
    say "ok   no secret value of .secrets*/ in artifacts/ or the log"
else
    while IFS= read -r finding; do
        [[ -z "$finding" ]] || problem "$finding"
    done <<<"$findings"
fi

# --- 4. verdict ----------------------------------------------------------------------------
if [[ -s "$FAILURES" ]]; then
    say "FAILED:"
    sed 's/^/  - /' "$FAILURES" | tee -a "$LOG" >&2
    [[ -z "$RESULTS" ]] || record_result "$RESULTS" failed 2>&1 | tee -a "$LOG" >&2
    exit 1
fi
say "PASSED"
[[ -z "$RESULTS" ]] || record_result "$RESULTS" passed 2>&1 | tee -a "$LOG" >&2
