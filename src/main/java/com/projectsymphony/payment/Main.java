package com.projectsymphony.payment;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.sql.SQLException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

public final class Main {
  private static final Logger LOG = Logger.getLogger(Main.class.getName());

  private Main() {}

  private static final ConcurrentHashMap<String, String> PAYMENTS = new ConcurrentHashMap<>();

  public static void main(String[] args) throws IOException {
    Config config = Config.fromEnvironment();
    String databaseUrl = System.getenv("PAYMENT_DATABASE_URL");
    String brokers = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
    boolean sagaMode = brokers != null && !brokers.isBlank();
    PostgresPaymentRepository repository =
        databaseUrl == null || databaseUrl.isBlank()
            ? null
            : new PostgresPaymentRepository(databaseUrl, System.getenv("REDIS_URL"), sagaMode);
    var relay =
        OutboxRelay.start(
            repository == null ? null : repository.dataSource(),
            System.getenv("KAFKA_BOOTSTRAP_SERVERS"));
    var simulator =
        new SimulatedPaymentGatewayAdapter(
            config.simulatorApproval(), config.simulatorLatencyMs(), config.simulatorFailureRate());
    var consumer =
        sagaMode
            ? new BookingConsumer(
                brokers,
                System.getenv().getOrDefault("SAGA_TOPIC_PREFIX", ""),
                new PaymentSaga(repository.dataSource(), simulator, simulator))
            : null;
    HttpServer server = start(config, repository, consumer);
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  server.stop(1);
                  if (consumer != null) {
                    consumer.close();
                  }
                  if (relay != null) {
                    relay.close();
                  }
                  if (repository != null) {
                    repository.close();
                  }
                }));
    LOG.info("payment service started");
  }

  static HttpServer start(Config config) throws IOException {
    return start(config, null);
  }

  static HttpServer start(Config config, PostgresPaymentRepository repository) throws IOException {
    return start(config, repository, null);
  }

  private static HttpServer start(
      Config config, PostgresPaymentRepository repository, BookingConsumer consumer)
      throws IOException {
    HttpServer server =
        HttpServer.create(
            new InetSocketAddress(
                config.httpAddress().substring(1).isEmpty()
                    ? 8080
                    : Integer.parseInt(config.httpAddress().substring(1))),
            0);
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/health", exchange -> respond(exchange, 200, "{\"status\":\"ok\"}"));
    server.createContext(
        "/ready",
        exchange -> {
          boolean ready =
              (repository == null || repository.ready()) && (consumer == null || consumer.active());
          respond(
              exchange,
              ready ? 200 : 503,
              ready ? "{\"status\":\"ready\"}" : "{\"status\":\"unavailable\"}");
        });
    server.createContext(
        "/metrics",
        exchange ->
            respond(exchange, 200, "# TYPE payment_service_up gauge\npayment_service_up 1\n"));
    server.createContext(
        "/v1/payments/intents",
        exchange -> {
          if (!exchange.getRequestMethod().equals("POST")) {
            respond(exchange, 405, "{\"error\":\"method_not_allowed\"}");
            return;
          }
          String body =
              new String(
                  readBounded(exchange.getRequestBody()), java.nio.charset.StandardCharsets.UTF_8);
          String paymentId = jsonString(body, "paymentId");
          String currency = jsonString(body, "currency");
          Long amount = jsonLong(body, "amountMinor");
          if (paymentId == null
              || paymentId.isBlank()
              || paymentId.length() > 100
              || currency == null
              || !currency.matches("[A-Z]{3}")
              || amount == null
              || amount <= 0) {
            respond(exchange, 400, "{\"error\":\"invalid_payment_intent\"}");
            return;
          }
          try {
            var provider =
                new SimulatedPaymentGatewayAdapter(
                    config.simulatorApproval(),
                    config.simulatorLatencyMs(),
                    config.simulatorFailureRate());
            if (repository != null) {
              String bookingId = jsonString(body, "bookingId");
              String customerId = jsonString(body, "customerUserId");
              String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
              if (bookingId == null || customerId == null) {
                respond(exchange, 400, "{\"error\":\"invalid_payment_intent\"}");
                return;
              }
              try {
                var result =
                    repository.authorize(
                        key,
                        UUID.fromString(paymentId),
                        UUID.fromString(bookingId),
                        UUID.fromString(customerId),
                        amount,
                        currency,
                        provider);
                respond(exchange, result.status(), result.body());
              } catch (PostgresIdempotencyStore.Conflict exception) {
                respond(exchange, 409, "{\"error\":\"idempotency_conflict\"}");
              } catch (IllegalArgumentException exception) {
                respond(exchange, 400, "{\"error\":\"invalid_payment_intent\"}");
              } catch (SQLException exception) {
                boolean conflict = "23505".equals(exception.getSQLState());
                respond(
                    exchange,
                    conflict ? 409 : 503,
                    conflict
                        ? "{\"error\":\"payment_conflict\"}"
                        : "{\"error\":\"payment_store_unavailable\"}");
              } catch (IllegalStateException exception) {
                respond(exchange, 503, "{\"error\":\"payment_provider_unavailable\"}");
              }
              return;
            }
            var result =
                provider.authorize(
                    new PaymentProvider.AuthorizationRequest(paymentId, amount, currency));
            String status = result.approved() ? "authorized" : "declined";
            String response =
                "{\"id\":\""
                    + escape(paymentId)
                    + "\",\"amountMinor\":"
                    + amount
                    + ",\"currency\":\""
                    + currency
                    + "\",\"status\":\""
                    + status
                    + "\",\"providerReference\":\""
                    + escape(result.providerReference())
                    + "\"}";
            PAYMENTS.put(paymentId, response);
            respond(exchange, result.approved() ? 201 : 402, response);
          } catch (IllegalStateException exception) {
            respond(exchange, 503, "{\"error\":\"payment_provider_unavailable\"}");
          }
        });
    server.createContext(
        "/v1/payments/",
        exchange -> {
          if (!exchange.getRequestMethod().equals("GET")) {
            respond(exchange, 405, "{\"error\":\"method_not_allowed\"}");
            return;
          }
          String id = exchange.getRequestURI().getPath().substring("/v1/payments/".length());
          if (repository != null) {
            try {
              var result = repository.find(UUID.fromString(id));
              respond(exchange, result.status(), result.body());
            } catch (IllegalArgumentException exception) {
              respond(exchange, 404, "{\"error\":\"payment_not_found\"}");
            } catch (SQLException exception) {
              respond(exchange, 503, "{\"error\":\"payment_store_unavailable\"}");
            }
            return;
          }
          String payment = PAYMENTS.get(id);
          respond(
              exchange,
              payment == null ? 404 : 200,
              payment == null ? "{\"error\":\"payment_not_found\"}" : payment);
        });
    server.start();
    return server;
  }

  private static byte[] readBounded(InputStream input) throws IOException {
    byte[] bytes = input.readNBytes(8193);
    if (bytes.length > 8192) {
      throw new IOException("request body too large");
    }
    return bytes;
  }

  private static String jsonString(String body, String key) {
    var matcher =
        java.util.regex.Pattern.compile("\\\"" + key + "\\\"\\s*:\\s*\\\"([^\\\"\\\\]*)\\\"")
            .matcher(body);
    return matcher.find() ? matcher.group(1) : null;
  }

  private static Long jsonLong(String body, String key) {
    var matcher =
        java.util.regex.Pattern.compile("\\\"" + key + "\\\"\\s*:\\s*([0-9]+)").matcher(body);
    try {
      return matcher.find() ? Long.parseLong(matcher.group(1)) : null;
    } catch (NumberFormatException exception) {
      return null;
    }
  }

  private static String escape(String value) {
    return value.replace("\\", "\\\\").replace("\"", "\\\"");
  }

  private static void respond(com.sun.net.httpserver.HttpExchange exchange, int status, String body)
      throws IOException {
    String requestId = exchange.getRequestHeaders().getFirst("X-Request-ID");
    if (requestId == null || !requestId.matches("[A-Za-z0-9._-]{1,128}")) {
      requestId = UUID.randomUUID().toString();
    }
    final String responseRequestId = requestId;
    exchange.getResponseHeaders().set("X-Request-ID", responseRequestId);
    exchange
        .getResponseHeaders()
        .set(
            "Content-Type",
            exchange.getRequestURI().getPath().equals("/metrics")
                ? "text/plain; version=0.0.4; charset=utf-8"
                : "application/json; charset=utf-8");
    byte[] bytes = (body + "\n").getBytes(java.nio.charset.StandardCharsets.UTF_8);
    exchange.sendResponseHeaders(status, bytes.length);
    try (var out = exchange.getResponseBody()) {
      out.write(bytes);
    }
    LOG.info(
        () ->
            "{\"timestamp\":\""
                + Instant.now()
                + "\",\"request_id\":\""
                + responseRequestId
                + "\",\"path\":\""
                + exchange.getRequestURI().getPath()
                + "\",\"status\":"
                + status
                + "}");
  }
}
