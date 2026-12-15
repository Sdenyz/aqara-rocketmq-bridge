# Service

> **HA08 development branch, unreleased.** The installation links and images below refer to upstream releases.
> Use the [fork release and rollback guide](../docs/ha08/release.md) for this branch.
> Do not run a second consumer against the same account.

Spring Boot service that:

- connects to Aqara RocketMQ using `APP_ID`, `KEY_ID`, and `APP_KEY`;
- consumes `resource_report` and `spec_report` messages from the Aqara topic named after `APP_ID`;
- exposes `GET /health` and a batched SSE `GET /events` stream;
- protects `GET /events` with `BRIDGE_TOKEN`.

## Main configuration

- `APP_ID`
- `KEY_ID`
- `APP_KEY`
- `BRIDGE_TOKEN`
- `MQ_NAMESRV_ADDR`
- `BRIDGE_PUBLIC_URL`
- `BATCH_INTERVAL_MS`

`BRIDGE_PUBLIC_URL` is required and is currently reported by `/health`. Aqara messages still arrive through RocketMQ, not through callbacks to that URL.

## Build

Use the Docker build in `docker/Dockerfile` if Maven is not installed locally.
