# Order Inventory Saga Go

A Go reference project demonstrating an asynchronous order-to-inventory workflow built with gRPC, Kafka, and PostgreSQL.

> **Scope:** this repository is a local learning and portfolio project. It demonstrates selected reliability patterns, but is not a production-ready commerce platform. See [Current guarantees and limitations](#current-guarantees-and-limitations).

## Contents

- [Architecture](#architecture)
- [Order lifecycle](#order-lifecycle)
- [Reliability model](#reliability-model)
- [Prerequisites](#prerequisites)
- [Run locally on Windows](#run-locally-on-windows)
- [Configuration](#configuration)
- [API and client usage](#api-and-client-usage)
- [Health checks](#health-checks)
- [Tests and verification](#tests-and-verification)
- [Troubleshooting](#troubleshooting)
- [Security notes](#security-notes)
- [Current guarantees and limitations](#current-guarantees-and-limitations)

## Architecture

```text
                         +----------------------+
                         |     test-client      |
                         +----------+-----------+
                                    | gRPC
                                    v
                  +-----------------+-----------------+
                  |             order-srv             |
                  | gRPC API / HTTP status / outbox   |
                  +--------+----------------+---------+
                           |                ^
               transaction|                | inventory result
                           v                |
                  +--------+--------+       |
                  |   PostgreSQL    |       |
                  | orders, outbox  |       |
                  +--------+--------+       |
                           | publish        |
                           v                |
                  +--------+----------------+---------+
                  |                Kafka              |
                  | orders             inventory-events|
                  +--------+----------------+---------+
                           |                ^
                           v                |
                  +--------+----------------+---------+
                  |          inventory-srv            |
                  | idempotent stock reservation      |
                  +----------------+------------------+
                                   |
                                   v
                             PostgreSQL
```

The services currently use the same PostgreSQL database configured by `DATABASE_URL`. Kafka topics are `orders` and `inventory-events`. The order service exposes a gRPC API and a small HTTP API for checking order status.

## Order lifecycle

1. The client calls `OrderAPI.CreateOrder` and supplies an `idempotency-key` gRPC metadata value.
2. The order service validates the request and, in one PostgreSQL transaction, writes the `PENDING` order and its `OrderCreated` outbox event.
3. A background publisher claims unpublished outbox rows and publishes them to Kafka. Failed publishes are retried with bounded exponential backoff.
4. The inventory service consumes the order event, atomically reserves stock when available, and saves an inventory decision keyed by order ID.
5. The inventory service publishes `APPROVED` or `REJECTED` to `inventory-events`. The order service consumes the result and updates the order.
6. Clients can poll `GET /orders/{orderID}` for the latest status.

## Reliability model

- **Transactional outbox:** order persistence and recording the event are atomic in PostgreSQL. Kafka availability is not required for the initial order transaction to commit.
- **At-least-once delivery:** a publisher or consumer can crash after a Kafka write and before recording/committing its progress. Duplicate messages are therefore possible; this project does not claim end-to-end exactly-once delivery.
- **Idempotent inventory decisions:** inventory records a decision per order ID in the same transaction as the stock reservation. Reprocessing an order event returns its prior decision instead of reserving stock again.
- **Idempotent order requests:** the same idempotency key and same request return the original order. Reusing the key with different request data returns gRPC `AlreadyExists`. Keys are persisted with a unique database index and currently have no expiry.
- **Graceful shutdown:** services listen for interrupt/termination signals and attempt to stop servers and workers cleanly.
- **Retry policy:** the outbox publisher retries failed Kafka writes with backoff capped at one minute. Inventory retries message processing failures without committing the Kafka offset.

## Prerequisites

- Go version from the module/workspace files.
- Docker Desktop with Docker Compose.
- PowerShell (examples below use Windows syntax).

## Run locally on Windows

### 1. Start infrastructure

From the repository root:

```powershell
Copy-Item .env.example .env
docker compose up -d --wait
docker compose ps
```

The Compose file binds PostgreSQL, Kafka, and ZooKeeper ports to `127.0.0.1`. The `.env` file is for local development only and must not be committed. Do not run `docker compose down -v` unless you intentionally want to delete local database and Kafka data.

If these containers are already running, check their health with `docker compose ps`; do not recreate or stop them just to run the Go services.

### 2. Start the inventory service

In a new PowerShell terminal:

```powershell
Set-Location C:\Users\tiberiu\Desktop\order-inventory-saga-go\inventory-srv
$env:DATABASE_URL = "host=127.0.0.1 user=postgres password=<POSTGRES_PASSWORD> dbname=saga_db port=5432 sslmode=disable"
$env:KAFKA_BROKERS = "127.0.0.1:9092"
go run .
```

Replace `<POSTGRES_PASSWORD>` with the value configured in `.env`, then keep the terminal open while testing.

### 3. Start the order service

In another PowerShell terminal:

```powershell
Set-Location C:\Users\tiberiu\Desktop\order-inventory-saga-go\order-srv
$env:DATABASE_URL = "host=127.0.0.1 user=postgres password=<POSTGRES_PASSWORD> dbname=saga_db port=5432 sslmode=disable"
$env:KAFKA_BROKERS = "127.0.0.1:9092"
go run .
```

Replace `<POSTGRES_PASSWORD>` with the value configured in `.env`. Keep this terminal open as well. If your local `.env` uses a different PostgreSQL password or port, update `DATABASE_URL` and `KAFKA_BROKERS` accordingly.

### 4. Check service readiness

From another terminal:

```powershell
curl.exe -i http://127.0.0.1:8080/readyz
curl.exe -i http://127.0.0.1:8081/readyz
```

An HTTP `200` means the service's configured readiness checks passed. The order service checks PostgreSQL. The inventory service checks PostgreSQL and Kafka connectivity.

### 5. Create and inspect an order

```powershell
Set-Location C:\Users\tiberiu\Desktop\order-inventory-saga-go\test-client
go run . -product product-1 -quantity 1
```

The client prints the order ID and idempotency key. A new order initially returns `PENDING`; inventory processing later changes it to `APPROVED` or `REJECTED`.

Check its latest status:

```powershell
go run . -status ORD-1
```

Replace `ORD-1` with the ID returned by the client.

## Configuration

The services read configuration from environment variables:

| Variable | Service | Default | Description |
|---|---|---|---|
| `DATABASE_URL` | order, inventory | Required | PostgreSQL connection string in lib/pq-style DSN format |
| `KAFKA_BROKERS` | order, inventory | `127.0.0.1:9092` | Comma-separated Kafka broker addresses |
| `GRPC_ADDR` | order | `127.0.0.1:50051` | gRPC listen address |
| `HTTP_ADDR` | order | `127.0.0.1:8080` | HTTP status and health listen address |
| `HEALTH_ADDR` | inventory | `127.0.0.1:8081` | Inventory health listen address |
| `INITIAL_PRODUCT_STOCK` | inventory | `10` | Initial non-negative stock for the demo product |

Compose variables:

| Variable | Default | Description |
|---|---|---|
| `POSTGRES_USER` | `postgres` | Local PostgreSQL username |
| `POSTGRES_PASSWORD` | Required | Local PostgreSQL password |
| `POSTGRES_DB` | `saga_db` | Local PostgreSQL database |
| `POSTGRES_PORT` | `5432` | Host port mapped to PostgreSQL |
| `KAFKA_PORT` | `9092` | Host port mapped to Kafka's external listener |
| `ZOOKEEPER_PORT` | `2181` | Host port mapped to ZooKeeper |

To configure inventory stock before its first start:

```powershell
$env:INITIAL_PRODUCT_STOCK = "25"
```

The seed is inserted only if `product-1` does not already exist. Restarting the service does not reset consumed stock.

## API and client usage

### Create an order

`CreateOrder` is a gRPC method defined in [`proto/saga.proto`](./proto/saga.proto). The request contains customer ID, product ID, quantity, and price. The order service requires exactly one `idempotency-key` metadata value.

The CLI generates a random key by default and prints it. If a client times out and the outcome is unknown, retry using **the same key and the same request**:

```powershell
go run . -customer customer-1 -product product-1 -quantity 1 -price 10 -idempotency-key <key-from-first-response>
```

Do not use a new key for a retry of the same logical operation, and do not reuse a key for a different order.

### Read order status

```http
GET /orders/{orderID}
```

Example:

```powershell
curl.exe -i http://127.0.0.1:8080/orders/ORD-1
```

The endpoint returns JSON with `order_id` and `status`.

### Health endpoints

Both services expose:

- `GET /healthz` — process-level liveness.
- `GET /readyz` — dependency readiness checks.

The order service endpoints use `HTTP_ADDR`; inventory endpoints use `HEALTH_ADDR`.

## Tests and verification

Run unit tests from each module directory:

```powershell
Set-Location C:\Users\tiberiu\Desktop\order-inventory-saga-go\inventory-srv
go test ./...

Set-Location C:\Users\tiberiu\Desktop\order-inventory-saga-go\order-srv
go test ./...

Set-Location C:\Users\tiberiu\Desktop\order-inventory-saga-go\test-client
go test ./...
```

The test-client module includes an opt-in end-to-end test. Start Compose and both services first, then run:

```powershell
Set-Location C:\Users\tiberiu\Desktop\order-inventory-saga-go\test-client
$env:RUN_INTEGRATION_TESTS = "1"
go test -run TestOrderSagaIntegration -v
```

The integration test submits an order for a deliberately unknown product, replays the same request with the same idempotency key, verifies that a different request with that key is rejected, and waits for the final `REJECTED` status. It writes a test order to the configured database.

### Validation status

Keep validation claims tied to actual test results. Unit tests for all three modules passed with `go test -vet=off ./...`. The default test command could not run because Windows Application Control blocked `vet.exe`. The end-to-end test was not run against live services, so the complete flow is not yet confirmed.

## Troubleshooting

### `Application Control policy has blocked this file`

Windows may block Go-generated executables under the local security policy. Do not disable or work around that policy. Ask the device administrator to review it or run the tests in an approved development environment. A successful build or readiness response for another service does not prove that the blocked service or end-to-end flow works.

### Readiness endpoint is not `200`

1. Confirm PostgreSQL and Kafka are running: `docker compose ps`.
2. Check that the environment variables point to the same host ports and credentials as Compose.
3. Inspect the service terminal for startup or connection errors.

### Order remains `PENDING`

Check that both services are running, the inventory consumer is connected to Kafka, and the order outbox publisher is active. Inspect both service logs and the Kafka/PostgreSQL container health before retrying. Reuse the original idempotency key if resubmitting the same logical order.

## Security notes

- `.env` is ignored by Git; keep real credentials there or in a secret manager, never in committed source or logs.
- `.env.example` contains a development-only password. Replace it for any shared environment.
- Compose publishes infrastructure ports only on localhost by default.
- The demo uses plaintext Kafka and insecure gRPC credentials for local development. Do not expose these listeners to untrusted networks.
- Use non-demo credentials, encrypted transport, authentication/authorization, managed secrets, and a production-grade deployment configuration before operating beyond an isolated development environment.

## Current guarantees and limitations

This project demonstrates an asynchronous workflow, not a complete production platform.

**Implemented patterns**

- PostgreSQL transaction for an order and its outbox event.
- Background Kafka outbox publisher with retry backoff and expiring row claims.
- Idempotency key for client retries.
- Atomic inventory reservation and a persisted per-order inventory decision.
- At-least-once message processing with duplicate-tolerant inventory decisions.
- Request validation, configurable local addresses, health/readiness endpoints, and signal-aware shutdown.

**Known limitations / next steps**

- `Price` is represented as `float64`; use integer minor currency units or a decimal type before handling real financial values.
- GORM `AutoMigrate` is used at startup; production deployments should use reviewed, versioned schema migrations.
- The inventory result event is published directly by the inventory consumer rather than through an inventory-side outbox. A crash between publishing and committing can result in duplicate result events.
- No authentication, authorization, TLS, rate limiting, or tenant isolation is configured.
- The local Compose Kafka/PostgreSQL setup is single-node and is not highly available.
- Logs are not yet structured, and there are no metrics, tracing, alerting, dead-letter workflow, or automated outbox retention policy.
- The integration test exercises a rejection path and idempotency behavior; additional tests should cover approval, infrastructure failures, restarts, and concurrent duplicate requests against real PostgreSQL and Kafka.

## Stopping local development

Use Ctrl+C in each service terminal. To stop the local infrastructure without deleting its persisted data:

```powershell
docker compose stop
```

To remove the containers and network:

```powershell
docker compose down
```

This Compose file does not declare a named data volume. Docker may retain the PostgreSQL image's anonymous volume after `down`, but it is not guaranteed to be reused automatically on the next `up`. Prefer `docker compose stop` when you want to stop the local stack and continue using the same container data. Avoid `docker compose down -v` unless you intentionally want to remove volumes.
