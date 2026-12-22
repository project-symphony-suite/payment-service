# Payment Service

Java 21 payment service with health/readiness/metrics, a provider-neutral port, simulator adapter, and HTTP payment intent flow. With `PAYMENT_DATABASE_URL`, simulated authorizations, transactions, ledger entries and idempotency results are stored in the service PostgreSQL database. Without it, the Phase 3 in-memory adapter remains available for isolated development. No real payment processing is performed.

## Requirements

Java 21, Maven 3.10.3, dbmate 2.39.0, Docker, Gitleaks 8.30.1, and OSV-Scanner 2.8.0. Install Maven and Java using your preferred package manager. The repository pins the runtime/build versions in `.tool-versions`.

## Run and configure

```sh
make run
```

`HTTP_ADDR` defaults to `:8080`; `SIMULATOR_APPROVE` defaults to `true`. `SIMULATOR_LATENCY_MS` adds 0–30000 ms delay and `SIMULATOR_FAILURE_RATE` configures a 0.0–1.0 simulated provider outage probability. The simulator never contacts a provider.

After starting the platform PostgreSQL profile, apply or inspect the owned schema with `make migrate` or `make migrate-status`. Set `PAYMENT_DATABASE_URL` to the service connection URL and optionally `REDIS_URL` to cache completed idempotency results. See the platform [migration standard](https://github.com/project-symphony-suite/project-symphony/blob/main/docs/DATABASE_MIGRATIONS.md); migrations do not create the database.

## Endpoints

- `GET /health`: process health.
- `GET /ready`: process and configured PostgreSQL readiness.
- `GET /metrics`: Prometheus text exposition.
- `POST /v1/payments/intents`: in PostgreSQL mode, send `Idempotency-Key` and JSON `{ "paymentId", "bookingId", "customerUserId", "amountMinor", "currency" }`. IDs are UUIDs. The memory adapter accepts the original `paymentId`, `amountMinor`, and `currency` fields.
- `GET /v1/payments/{paymentId}`: reads the payment record.

Responses include `X-Request-ID`. Logs are structured JSON records.

The intent, simulated authorization transaction, ledger entry and idempotency result commit together. Reusing a key with different input returns `409`; Redis caches results for 300 seconds and falls back to PostgreSQL on outage or expiry. Real provider reconciliation and the booking saga remain Phase 6 work.

## Quality commands

Run `make fmt`, `make fmt-check`, `make lint`, `make typecheck`, `make test`, `make test-integration`, `make build`, `make scan`, or `make check`. `make hooks` installs the pre-commit and pre-push gates. Do not bypass hooks.
Apply migrations before `make test-integration`; it uses local PostgreSQL and Redis with synthetic records and cleans up its database fixtures.

## Container

```sh
docker build -t payment-service:local .
docker run --rm -p 8080:8080 payment-service:local
```

## Integration boundary

Application code calls the `PaymentProvider` port. `SimulatedPaymentGatewayAdapter` is the only adapter in this scaffold; it never contacts an external provider. Domain logic must not depend on provider SDKs or provider-specific types.
