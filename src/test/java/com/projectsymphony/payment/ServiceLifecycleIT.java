package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class ServiceLifecycleIT {
  private static final String DATABASE = System.getenv("PAYMENT_DATABASE_URL");

  private static Config config(double failure) throws Exception {
    try (var socket = new ServerSocket(0)) {
      return new Config(":" + socket.getLocalPort(), false, 0, failure);
    }
  }

  private static HttpResponse<String> send(Main.Service service, String path, String body)
      throws Exception {
    var request =
        HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + service.server().getAddress().getPort() + path))
            .timeout(java.time.Duration.ofSeconds(5));
    if (!body.isEmpty())
      request
          .header("Idempotency-Key", UUID.randomUUID().toString())
          .POST(HttpRequest.BodyPublishers.ofString(body));
    try (var client = HttpClient.newHttpClient()) {
      return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
  }

  private static String intent(UUID id) {
    return """
   {"paymentId":"%s","bookingId":"%s","customerUserId":"%s","currency":"USD","amountMinor":20}
   """
        .formatted(id, UUID.randomUUID(), UUID.randomUUID());
  }

  @Test
  void standaloneDeclineAndFailures() throws Exception {
    var id = UUID.randomUUID();
    String path = "/v1/payments/";
    try (var service = Main.launch(config(0), Map.of())) {
      assertEquals(404, send(service, path + id, "").statusCode());
      assertEquals(402, send(service, path + "intents", intent(id)).statusCode());
      assertTrue(send(service, path + id, "").body().contains("declined"));
    }
    for (var env :
        java.util.List.of(
            Map.of("PAYMENT_DATABASE_URL", " ", "KAFKA_BOOTSTRAP_SERVERS", " "),
            Map.of("PAYMENT_DATABASE_URL", DATABASE))) {
      try (var service = Main.launch(config(1), env)) {
        var result = send(service, path + "intents", intent(id));
        assertEquals(503, result.statusCode());
        assertTrue(result.body().contains("provider_unavailable"));
      }
    }
  }

  @Test
  void startsWorkersAndStopsThem() throws Exception {
    String brokers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    var settings = config(0);
    assertThrows(
        IllegalArgumentException.class,
        () -> Main.launch(settings, Map.of("KAFKA_BOOTSTRAP_SERVERS", brokers)));
    assertThrows(
        IllegalArgumentException.class, () -> BookingConsumer.validatePrefix("bad prefix"));
    var service =
        Main.launch(
            settings,
            Map.of(
                "KAFKA_BOOTSTRAP_SERVERS",
                brokers,
                "SAGA_TOPIC_PREFIX",
                "test." + UUID.randomUUID() + ".",
                "PAYMENT_DATABASE_URL",
                DATABASE));
    var worker = java.util.Objects.requireNonNull(service.consumer());
    try (service) {
      assertEquals(200, send(service, "/ready", "").statusCode());
      assertTrue(worker.active());
    }
    assertTrue(!worker.active());
  }

  @Test
  void validatesSettingsAndRequest() {
    var defaults =
        PostgresIdempotencyStore.connectionConfig("postgres://payment@localhost/payment");
    assertEquals("jdbc:postgresql://localhost:5432/payment", defaults.getJdbcUrl());
    assertEquals("", defaults.getPassword());
    assertThrows(
        IllegalArgumentException.class,
        () -> new PostgresIdempotencyStore(DATABASE, "invalid uri"));
    var provider = new SimulatedPaymentGatewayAdapter(true);
    for (var request :
        java.util.List.of(
            new PaymentProvider.AuthorizationRequest(" ", 1, "USD"),
            new PaymentProvider.AuthorizationRequest("p", 1, "usd"))) {
      assertThrows(IllegalArgumentException.class, () -> provider.authorize(request));
    }
  }

  @Test
  void failsClosedAfterDatabaseShutdown() throws Exception {
    try (var service = Main.launch(config(0), Map.of("PAYMENT_DATABASE_URL", DATABASE))) {
      java.util.Objects.requireNonNull(service.repository()).dataSource().close();
      var result = send(service, "/v1/payments/intents", intent(UUID.randomUUID()));
      assertEquals(503, result.statusCode());
      assertTrue(result.body().contains("store_unavailable"));
    }
  }

  @Test
  void releasesWorkersWhenPortIsBusy() throws Exception {
    try (var socket = new ServerSocket(0)) {
      var settings = new Config(":" + socket.getLocalPort(), true);
      String kafka = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
      var env =
          Map.of(
              "PAYMENT_DATABASE_URL",
              DATABASE,
              "KAFKA_BOOTSTRAP_SERVERS",
              kafka,
              "SAGA_TOPIC_PREFIX",
              "test." + UUID.randomUUID() + ".");
      assertThrows(java.net.BindException.class, () -> Main.launch(settings, env));
    }
  }

  @Test
  void disconnectedWorkerReportsNotReady() throws Exception {
    var kafka = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    try (var service =
        Main.launch(
            config(0),
            Map.of(
                "PAYMENT_DATABASE_URL",
                DATABASE,
                "KAFKA_BOOTSTRAP_SERVERS",
                kafka,
                "SAGA_TOPIC_PREFIX",
                "test." + UUID.randomUUID() + "."))) {
      java.util.Objects.requireNonNull(service.consumer()).close();
      assertEquals(503, send(service, "/ready", "").statusCode());
    }
  }

  @Test
  void rejectsMissingInputs() {
    for (String missing : new String[] {null}) {
      assertThrows(IllegalArgumentException.class, () -> new Config(missing, true));
      var provider = new SimulatedPaymentGatewayAdapter(true);
      assertThrows(
          IllegalArgumentException.class,
          () -> provider.authorize(new PaymentProvider.AuthorizationRequest(missing, 1, "USD")));
      assertThrows(
          IllegalArgumentException.class,
          () ->
              provider.authorize(new PaymentProvider.AuthorizationRequest("payment", 1, missing)));
    }
  }

  @Test
  void relayCanStopWhileBackingOffAfterDatabaseFailure() throws Exception {
    var retry = new java.util.concurrent.CountDownLatch(1);
    var log = java.util.logging.Logger.getLogger(OutboxRelay.class.getName());
    var listener =
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord record) {
            if (record.getMessage().startsWith("Outbox unavailable")) {
              retry.countDown();
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    log.addHandler(listener);
    try (var repo = new PostgresPaymentRepository(DATABASE, null)) {
      var pool = repo.dataSource();
      pool.close();
      String kafka = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
      try (var relay =
          java.util.Objects.requireNonNull(
              OutboxRelay.start(pool, kafka, "test." + UUID.randomUUID() + "."))) {
        assertTrue(retry.await(5, java.util.concurrent.TimeUnit.SECONDS));
      }
    } finally {
      log.removeHandler(listener);
    }
  }
}
