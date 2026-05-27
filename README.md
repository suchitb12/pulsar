# Pulsar Demo — Go Producer & Consumer

A local Pulsar standalone broker, a Go producer that publishes JSON events, and a Go consumer that writes them to a CSV file.

## Layout

```
.
├── docker-compose.yml            # Pulsar 3.3.0 standalone (broker + bookie + metadata in one container)
├── go.mod / go.sum               # Go module manifest (≈ pom.xml / build.gradle.kts)
├── cmd/
│   ├── producer/main.go          # publishes N JSON events to a topic
│   └── consumer/main.go          # consumes the topic and appends each message to events.csv
└── internal/
    ├── event/event.go            # shared Event struct (the wire format)
    └── logging/logging.go        # shared slog (structured JSON) logger setup
```

`internal/` is a Go convention: code under it can only be imported by packages within the same module. It's how Go expresses "package-private to this repo." `cmd/` is the convention for `main`-package entry points — one subdirectory per binary.

## Prerequisites

| Tool | Why | Install |
|---|---|---|
| **Docker** | Runs the Pulsar broker locally | Docker Desktop, or `brew install --cask docker` |
| **Go 1.22+** | Compiles producer/consumer | `brew install go` or [go.dev/dl](https://go.dev/dl/) |

Verify:

```bash
docker --version
go version
```

## 1. Start the Pulsar broker

From the project root:

```bash
docker compose up -d
```

This pulls `apachepulsar/pulsar:3.3.0` and starts standalone mode, which bundles the broker (port `6650`), admin API (port `8080`), a BookKeeper bookie, and the metadata store in a single container. Fine for local dev, not for production.

Wait until the healthcheck passes (~30s on first run):

```bash
docker compose ps
# Look for STATUS: Up (healthy)
```

Tail the logs if you want to watch it come up:

```bash
docker compose logs -f pulsar
```

## 2. Download Go dependencies

```bash
go mod tidy
```

This resolves the imports in `cmd/producer/main.go` and `cmd/consumer/main.go`, downloads `pulsar-client-go`, `uuid`, and `envconfig` (plus transitive deps) into the module cache, and writes/updates `go.sum`. Closest Java analogue: `mvn dependency:resolve` or a Gradle dependency refresh.

Sanity-check it compiles:

```bash
go build ./...
```

No output means success.

## 3. Run the consumer (terminal 1)

```bash
go run ./cmd/consumer
```

Output (JSON, one record per line — that's `slog`'s `JSONHandler`):

```json
{"time":"...","level":"INFO","msg":"consumer started","broker":"pulsar://localhost:6650","topic":"persistent://public/default/events","subscription":"csv-writer","out":"events.csv"}
```

The consumer creates a `Shared` subscription named `csv-writer`, starts from the earliest available message, and appends a row to `events.csv` for every message it acks. A header row is written the first time the file is created.

Leave this running.

## 4. Run the producer (terminal 2)

In a second terminal:

```bash
go run ./cmd/producer
```

Default behavior: publish 10 messages, 500ms apart, then exit. You'll see JSON log lines like:

```json
{"time":"...","level":"INFO","msg":"sent","id":"8d3f...","msg_id":"..."}
```

…and in the consumer terminal:

```json
{"time":"...","level":"INFO","msg":"wrote","id":"8d3f...","msg_id":"..."}
```

## 5. Inspect the CSV

```bash
cat events.csv
```

```
id,timestamp,payload
8d3f...,2026-05-27T12:34:56.789Z,event #0
...
```

## Stopping

- **Consumer**: `Ctrl+C` — it handles `SIGINT` and shuts down cleanly.
- **Producer**: exits on its own after `PRODUCER_COUNT` messages, or `Ctrl+C` for early termination.
- **Broker**: `docker compose down` (add `-v` to wipe message data on next start).

## Configuration (environment variables)

Both binaries read their configuration from env vars at startup via [`envconfig`](https://github.com/kelseyhightower/envconfig). No flags. This matches how the service will run in production (config injected by the container runtime / k8s manifest).

### Shared

| Env var | Default | Meaning |
|---|---|---|
| `PULSAR_BROKER_URL` | `pulsar://localhost:6650` | Broker URL |
| `PULSAR_TOPIC` | `persistent://public/default/events` | Topic |
| `LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |

### Producer-only

| Env var | Default | Meaning |
|---|---|---|
| `PRODUCER_COUNT` | `10` | Number of messages (`0` = run forever) |
| `PRODUCER_INTERVAL` | `500ms` | Delay between sends — any `time.Duration` string |

### Consumer-only

| Env var | Default | Meaning |
|---|---|---|
| `PULSAR_SUBSCRIPTION` | `csv-writer` | Subscription name |
| `CSV_OUT_PATH` | `events.csv` | Output CSV path |

### Examples

```bash
# Producer: publish 100 messages as fast as possible
PRODUCER_COUNT=100 PRODUCER_INTERVAL=0 go run ./cmd/producer

# Consumer: write to a different file with a fresh subscription, at debug level
PULSAR_SUBSCRIPTION=csv-writer-v2 CSV_OUT_PATH=events-v2.csv LOG_LEVEL=debug \
  go run ./cmd/consumer
```

## Common issues

- **`connection refused` on 6650** — broker isn't up yet. Wait for `docker compose ps` to show `(healthy)`.
- **Consumer sees no messages even though producer ran** — you may have created the subscription *after* the producer published. With this code that's fine (subscription starts from `Earliest`), but if you rename the subscription, the old cursor is abandoned and a new one starts at the configured initial position.
- **`go: command not found`** — Go isn't on your PATH. Re-open the terminal after `brew install go`, or check `which go`.
- **`go mod tidy` complains about checksum** — delete `go.sum` and re-run, or run `go clean -modcache` if the cache is corrupted.
- **Logs are JSON and hard to read locally** — pipe through [`jq`](https://stedolan.github.io/jq/) for pretty output: `go run ./cmd/consumer 2>&1 | jq`.

## What's intentionally *not* production-shaped (yet)

This scaffold now has the right *shape* (cmd/internal layout, env config, structured logs) but still skips several production essentials:

- **No auth.** Standalone has auth disabled. Real clusters use JWT or mTLS.
- **No schema.** Messages are raw JSON bytes. Production should publish via a registered schema (Avro/Protobuf/JSON Schema) for compatibility checking.
- **No DLQ, no retry topic.** A bad message currently logs and acks. Production should route poison messages to a dead-letter topic.
- **No metrics / tracing.** Production services expose Prometheus metrics and propagate OpenTelemetry traces through message properties.
- **No `/healthz` or `/readyz`.** k8s won't know when the consumer is actually ready to receive.
