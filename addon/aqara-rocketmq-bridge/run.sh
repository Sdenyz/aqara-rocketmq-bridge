#!/usr/bin/with-contenv bash
set -euo pipefail

# Supervisor validates and writes these options before starting the add-on.
read_bridge_option() {
    jq -er --arg key "$1" '.[$key] | select(type == "string" and length > 0)' /data/options.json
}

export APP_ID
APP_ID="$(read_bridge_option 'app_id')"

export KEY_ID
KEY_ID="$(read_bridge_option 'key_id')"

export APP_KEY
APP_KEY="$(read_bridge_option 'app_key')"

export BRIDGE_TOKEN
BRIDGE_TOKEN="$(read_bridge_option 'bridge_token')"

export MQ_NAMESRV_ADDR
MQ_NAMESRV_ADDR="$(read_bridge_option 'mq_namesrv_addr')"

export BRIDGE_PUBLIC_URL
BRIDGE_PUBLIC_URL="$(read_bridge_option 'bridge_public_url')"

umask 077
export JOURNAL_DIRECTORY=/data/ha08-journal
install -d -m 0700 -o bridge -g bridge "$JOURNAL_DIRECTORY"
unset SUPERVISOR_TOKEN HASSIO_TOKEN
exec setpriv --reuid=bridge --regid=bridge --clear-groups --no-new-privs \
    java -Xms32m -Xmx256m -jar /app/bridge.jar
