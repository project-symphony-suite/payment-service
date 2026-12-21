# Payment Service

Java 21 payment service with health/readiness/metrics, a provider-neutral port, simulator adapter, and HTTP payment intent flow. The Phase 4 Payment schema migration and migration commands are present; the runtime still keeps records in memory, so ledger persistence and idempotency storage remain unfinished. No real payment processing is performed.

## Requirements

Java 21, Maven 3.10.3, dbmate 2.39.0, Docker, Gitleaks 8.30.1, and OSV-Scanner 2.8.0. Install Maven and Java using your preferred package manager. The repository pins the runtime/build versions in `.tool-versions`.

## Run and configure

```sh
make run
```

`HTTP_ADDR` defaults to `:8080`; `SIMULATOR_APPROVE` defaults to `true`. `SIMULATOR_LATENCY_MS` adds 0–30000 ms delay and `SIMULATOR_FAILURE_RATE` configures a 0.0–1.0 simulated provider outage probability. The simulator never contacts a provider.

After starting the platform PostgreSQL profile, apply or inspect the owned schema with `make migrate` or `make migrate-status`. `PAYMENT_DATABASE_URL` can override the local-only default. See the platform [migration standard](https://github.com/project-symphony-suite/project-symphony/blob/main/docs/DATABASE_MIGRATIONS.md); the service migration command does not create its database.

## Endpoints

- `GET /health`: process health.
- `GET /ready`: process-only readiness; persistence checks are deferred until Phase 4.
- `GET /metrics`: Prometheus text exposition.
- `POST /v1/payments/intents`: JSON `{ "paymentId", "amountMinor", "currency" }`; returns an authorized/declined result from the simulator.
- `GET /v1/payments/{paymentId}`: reads a payment record created in this process.

Responses include `X-Request-ID`. Logs are structured JSON records.

## Quality commands

Run `make fmt`, `make fmt-check`, `make lint`, `make typecheck`, `make test`, `make test-integration`, `make build`, `make scan`, or `make check`. `make hooks` installs the pre-commit and pre-push gates. Do not bypass hooks.

## Container

```sh
docker build -t payment-service:local .
docker run --rm -p 8080:8080 payment-service:local
```

## Integration boundary

Application code calls the `PaymentProvider` port. `SimulatedPaymentGatewayAdapter` is the only adapter in this scaffold; it never contacts an external provider. Domain logic must not depend on provider SDKs or provider-specific types.
