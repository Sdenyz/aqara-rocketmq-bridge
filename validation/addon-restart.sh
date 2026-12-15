#!/usr/bin/env bash
# Two fresh containers share one disposable Supervisor-style /data volume.
set -euo pipefail
image=${1:?Supply a locally built add-on image}
volume=$(docker volume create)
container=
cleanup() {
    if [[ -n "$container" ]]; then
        docker stop "$container" >/dev/null || true
    fi
    for attempt in {1..20}; do
        if docker volume rm "$volume" >/dev/null 2>/dev/null; then
            return
        fi
        sleep 1
    done
    echo "Could not release test volume" >&2
    return 1
}
trap cleanup EXIT
opts=(--rm --network none --hostname localhost -v "$volume:/data")
docker run "${opts[@]}" --entrypoint /bin/bash "$image" -c '
    umask 077
    cat >/data/options.json <<EOF
{"app_id":"local","key_id":"dummy","app_key":"local-test-key","bridge_token":"local-test-token",
 "mq_namesrv_addr":"127.0.0.1:9876","bridge_public_url":"http://localhost:8080"}
EOF'
for pass in 1 2; do
    container=$(docker run -d "${opts[@]}" -e ROCKETMQ_ENABLED=false "$image")
    for attempt in {1..60}; do
        docker inspect "$container" >/dev/null || exit 1
        if docker exec "$container" curl -fsS http://127.0.0.1:8080/health >/dev/null 2>&1; then
            break
        fi
        sleep 1
    done
    docker exec "$container" sh -ec '
        test "$(stat -c %a:%u /data/ha08-journal)" = 700:10001
        test "$(stat -c %a:%u /data/ha08-journal/events.db)" = 600:10001
        curl -fsS http://127.0.0.1:8080/health | jq -e ".rocketmqEnabled == false" >/dev/null
        curl -fsS -H "Authorization: Bearer local-test-token" http://127.0.0.1:8080/v2/health |
          jq -e ".journal.available and .journal.writable" >/dev/null
    '
    hello=$(docker exec "$container" sh -c '
        curl -sN --max-time 2 -H "Authorization: Bearer local-test-token" http://127.0.0.1:8080/v2/events |
            sed -n "s/^data: *//p" | head -1')
    stream=$(jq -er '.journal.streamId' <<<"$hello")
    generation=$(jq -er '.journal.generation' <<<"$hello")
    if [[ "$pass" == 1 ]]; then
        original=$stream
        boot=$generation
    else
        [[ -n "$stream" && "$original" == "$stream" && "$boot" != "$generation" ]]
    fi
    docker stop "$container" >/dev/null
    container=
done
echo "PASS persistent stream identity, new generation, private journal and disabled broker"
