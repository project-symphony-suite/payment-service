# Payment Service

Java 21 scaffold for the Project Symphony payment bounded context. It currently provides process health, readiness and metrics plus a provider-neutral payment port and deterministic simulator. It does not implement payment intents, ledger persistence, HTTP payment flows, or real payment processing.

## Requirements

Java 21, Maven 3.10.3, Docker, Gitleaks 8.30.1, and OSV-Scanner 2.8.0. Install Maven and Java using your preferred package manager. The repository pins the runtime/build versions in `.tool-versions`.

## Run and configure

```sh
make run
```

`HTTP_ADDR` defaults to `:8080`; `SIMULATOR_APPROVE` defaults to `true`. The simulator is deterministic and suitable only for tests and local learning.

## Endpoints

- `GET /health`: process health.
- `GET /ready`: process-only readiness; persistence checks are deferred until Phase 4.
- `GET /metrics`: Prometheus text exposition.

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
