#!/bin/sh
# [E139] Run every venue's canary once. The intl build also runs the
# venue-neutral checks (--shared), so they run once. Each build alerts on its
# own failures. Extra arguments (--no-alert, --alert-ok) pass through.
# Exit status: the worst of the three (0 all passed, 1 a check failed,
# 2 a usage error or an alert that could not be sent, 124 a timeout).
ENV_FILE="${CANARY_ENV_FILE:-/run/canary.env}"
if [ ! -r "$ENV_FILE" ]; then
    echo "run.sh: $ENV_FILE is not readable (mount the canary's own env file there)" >&2
    exit 2
fi
worst=0
for v in intl kalshi us; do
    extra=""
    [ "$v" = intl ] && extra="--shared"
    echo "── $v ──"
    timeout 300 "/canary/dradis-canary-$v" --env-file "$ENV_FILE" $extra "$@"
    rc=$?
    [ "$rc" -gt "$worst" ] && worst=$rc
done
exit "$worst"
