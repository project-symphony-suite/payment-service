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
- `GET /ready`: process, configured PostgreSQL readiness and Kafka worker liveness.
- `GET /metrics`: Prometheus text exposition.
- `POST /v1/payments/intents`: in PostgreSQL mode, send `Idempotency-Key` and JSON `{ "paymentId", "bookingId", "customerUserId", "amountMinor", "currency" }`. IDs must be full UUIDs in 8-4-4-4-12 hexadecimal format on HTTP paths and in request bodies (either case accepted). The memory adapter accepts the original `paymentId`, `amountMinor`, and `currency` fields.
- `GET /v1/payments/{paymentId}`: reads the payment record.

Responses include `X-Request-ID`. Logs are structured JSON records.

The intent, simulated authorization transaction, ledger entry and idempotency result commit together. Reusing a key with different input returns `409`; Redis caches results for 300 seconds and falls back to PostgreSQL on outage or expiry. Idempotent replays reproduce the original response. Read the payment resource for the current status after compensation.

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

## Required quality

Pull requests and merge groups run on fresh PostgreSQL 17.2 and Redis 7.4.2 containers. To reproduce locally, use the Java and Maven versions in `.tool-versions`, install dbmate 2.39.0, OSV-Scanner 2.8.0 and Gitleaks 8.30.1 from their upstream releases on PATH, and start Docker. Point the service database and Redis URLs at disposable local instances before running these commands.

```sh
make migrate migrate-status
make check test-integration
gitleaks git --redact --no-banner .
make scan-image
```

The image scan uses Trivy 0.69.3 in Docker and fails on high or critical vulnerabilities. If migrations or integration checks cannot connect, verify the service database already exists and both stores are healthy. Override `MVN`, `OSV` or `DBMATE` for custom executable locations.

## Phase 5 transactional outbox

Run `make migrate` before enabling the writer. PostgreSQL triggers append payment.authorized and payment.failed to `payment_outbox` in the same transaction as each transition. Idempotent replay does not generate a new transition. A rollback removes the corresponding event. Existing records are not backfilled.

Configure `PAYMENT_DATABASE_URL` and set `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` for the local plaintext broker, then run `make run`. Provision `ps.payment.v1` as specified in the platform event catalog first. Without broker configuration PostgreSQL still records pending events for later delivery. The in-memory adapter cannot publish.

The relay sends the v1 JSON envelope keyed by aggregate UUID with all-replica acknowledgement and producer idempotence. Each transaction locks one pending event. Other workers skip it and cannot overtake it for the same aggregate. Failed sends increment the durable attempt count and retry with exponential jitter up to 64 seconds. Investigate an increasing backlog using the query below. Restore the broker or correct the configuration and restart the service to continue. Preserve the original event IDs. A crash after delivery but before PostgreSQL commits the checkpoint can repeat an event, so consumers must deduplicate by event ID.

```sql
SELECT count(*), min(created_at), max(attempts)
FROM payment_outbox WHERE published_at IS NULL;
```

For `make test-integration`, use a disposable migrated database without a competing relay, Redis, and a Kafka broker with topic creation and deletion allowed (default localhost port 9092). The suite creates unique topics, rolls back a transition, injects broker failure, interrupts checkpointing after a real acknowledgement and verifies identical replay before cleanup. GitHub provisions all three dependencies for each run.

## Phase 6 booking saga

Run the new migration before starting the worker. Apply the platform's topic provisioning and ensure `ps.booking.v1`, `ps.payment.v1` and `ps.payment.v1.saga.dlq` exist. With `PAYMENT_DATABASE_URL` set, `KAFKA_BOOTSTRAP_SERVERS=localhost:9092 make run` starts the HTTP service, outbox relay and booking consumer. An optional `SAGA_TOPIC_PREFIX` prepends the same literal prefix to every Kafka topic and the group for isolated drills. Use an isolated database with each prefix since the outbox belongs to one deployment.

- The `ps.payment.v1.saga` group reads from the earliest available offset on first use. A valid booking creation carries an amount, currency, payment UUID and expiry. Historical events without saga fields and confirmations need no action. A creation already past its deadline creates a durable closed marker. Replaying an existing payment after its original deadline leaves the decision intact.
- When Kafka is configured, only validated events can initiate authorization. HTTP requests can replay a matching payment with an idempotency key. An unmatched request returns 409, including a request racing ahead of the creation event. In standalone database mode HTTP may create one intent per booking. The memory adapter is only for isolated demonstrations.
- A PostgreSQL transaction serializes each booking and binds its customer and payment identifiers. Inbox ID, intent, simulator transaction, ledger and outcome event commit atomically. A declined authorization emits `payment.failed` without an authorization ledger entry.
- Cancellation or expiry before creation blocks subsequent authorization. After approval the same event voids the authorization, marks the intent CANCELLED, appends one negative ADJUSTMENT and emits `payment.voided`. A late approval converges via Booking's terminal event. Only simulated operations are supported.
- The consumer commits offsets after the database commits or after Kafka acknowledges a rejected event on the DLQ. The DLQ records only source coordinates and a reason. Diagnose malformed records or conflicting identifiers while the source record is retained. Dependency errors leave the offset uncommitted and rejoin with capped exponential jitter. Investigate consumer lag and restore the unavailable dependency before retention expires. Offset replay is safe because each event and booking decision is durable.

The migration retains historical intent rows. A partial unique index applies to new writes. Stop the worker before rollback and preserve its tables for recovery. Prefer a forward migration in shared environments. `make check test-integration` exercises the event contract, concurrent delivery, deadline replay, reordered expiry, retry after provider failure, DLQ acknowledgement, and balanced compensation on isolated Kafka topics and synthetic PostgreSQL rows.

## Runtime safety checks


The required GitHub pull request job runs `make check test-integration` on Java 21.
The clean compiler pass enables Error Prone and NullAway for service and test code.
Mark optional references with JSpecify `@Nullable` and handle them before use.
SpotBugs and PMD check production code alongside Checkstyle and Spotless.

The integration target runs unit and integration tests together against the migrated
database, Redis and Kafka. JaCoCo requires over 95% coverage for both lines and branches
across the service. Open `target/site/jacoco/index.html` to inspect missed branches.
The tests include malformed HTTP and event data, database outages and concurrent
idempotency requests. These checks reduce risk. New runtime failures still need a
regression test for the specific inputs and timing involved.

## Currency v1

HTTP and Kafka use the [shared currency catalog](https://github.com/project-symphony-suite/project-symphony/blob/main/contracts/events/currency-v1.json).
Before migration compare distinct currency values in payment_intents and ledger_entries
with that snapshot. Reconcile exceptions with the authoritative payment records.
The migration validates both tables and aborts on unsupported historical codes.
It never converts amounts. Apply it before deploying the worker. Update the Java
set and database catalog together before producers start publishing new codes.
