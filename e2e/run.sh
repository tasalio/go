#!/usr/bin/env bash
# Runs one e2e app against the spec's mock ingest and checks what arrived.
#   e2e/run.sh <app> <order route> <panic route> [ROUTER]
# MOCK is the mock's URL for the checker; APP_MOCK is the URL the app uses (defaults to MOCK).
# GO_RUN overrides how the app is run (CI runs go directly; locally it may be a docker command).
set -euo pipefail
app="$1" route="$2" panic_route="$3"
here="$(cd "$(dirname "$0")" && pwd)"
curl -fsS -X POST "$MOCK/__reset" >/dev/null
(cd "$here/apps/$app" && TASALIO_HOST="${APP_MOCK:-$MOCK}" TASALIO_KEY=tsl_sk_e2e ${GO_RUN:-go run .})
node "$here/check.mjs" "$MOCK" "$route" "$panic_route"
