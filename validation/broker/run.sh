#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${JAVA_HOME:?Set JAVA_HOME to a Linux JDK 17}"
mvn -B dependency:copy-dependencies -DoutputDirectory=target/lib
"$JAVA_HOME/bin/javac" -cp 'target/lib/*' -d target LocalBroker.java
# Optional export of synthetic response bodies for strict dev.8 validation.
capture=()
if [[ "${HA08_CAPTURE_REPLAY:-0}" == 1 ]]; then
    evidence=$(mktemp -d "${TMPDIR:-/tmp}/ha08-replay.XXXXXXXX")
    capture=(-v "$evidence:/evidence")
    printf 'Synthetic replay directory: %s\n' "$evidence"
fi
# No published ports, host credentials, host home or persistent broker data.
docker --host=unix:///var/run/docker.sock run --rm --network none --hostname localhost --entrypoint /bin/bash \
    "${capture[@]}" -v "$JAVA_HOME:/java:ro" -v "$PWD/target:/test:ro" \
    -v "$PWD/../../service/target/aqara-rocketmq-bridge-0.1.0-SNAPSHOT.jar:/bridge.jar:ro" \
    ghcr.io/home-assistant/amd64-base-debian:bookworm -c '
    cd /tmp
    exec timeout 180 /java/bin/java -Xmx384m -Duser.home=/tmp -Dtls.server.mode=disabled \
        --add-opens java.base/jdk.internal.ref=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED --add-exports java.base/sun.nio.ch=ALL-UNNAMED \
        -cp "/test:/test/lib/*" LocalBroker'
