package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class RuntimeSafetyIT {

  @Test
  void duplicateRequestsAreSerializedWithoutCache() throws Exception {
    String database = System.getenv("PAYMENT_DATABASE_URL");
    String key = UUID.randomUUID().toString();
    try (var store =
            new PostgresIdempotencyStore(database.replace("postgres:", "postgresql:"), "");
        var tasks = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
      var calls = new java.util.concurrent.atomic.AtomicInteger();
      PostgresIdempotencyStore.Work work =
          connection ->
              new PostgresIdempotencyStore.Result(201, Integer.toString(calls.incrementAndGet()));
      for (String bad : new String[] {null, " ", "x".repeat(201)}) {
        assertThrows(IllegalArgumentException.class, () -> store.execute(bad, "request", work));
      }
      try {
        var start = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.Callable<PostgresIdempotencyStore.Result> run =
            () -> {
              start.await();
              return store.execute(key, "request", work);
            };
        var a = tasks.submit(run);
        var c = tasks.submit(run);
        start.countDown();
        assertEquals(
            a.get(10, java.util.concurrent.TimeUnit.SECONDS),
            c.get(10, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(1, calls.get());
        assertThrows(
            PostgresIdempotencyStore.Conflict.class, () -> store.execute(key, "different", work));
      } finally {
        try (var conn = store.dataSource().getConnection();
            var delete =
                conn.prepareStatement("DELETE FROM idempotency_records WHERE idempotency_key=?")) {
          delete.setString(1, key);
          delete.executeUpdate();
        }
      }
    }
  }

  private static int send(HttpClient client, String method, String path, String body)
      throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create(path))
            .timeout(java.time.Duration.ofSeconds(5))
            .header("X-Request-ID", "bad id")
            .method(method, HttpRequest.BodyPublishers.ofString(body))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
  }

  private static int postWithKey(HttpClient client, String path, String body) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create(path))
            .timeout(java.time.Duration.ofSeconds(5))
            .header("Idempotency-Key", UUID.randomUUID().toString())
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
  }

  @Test
  void rejectsMalformedAndUnavailableRequests() throws Exception {
    int port;
    try (var socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    try (var repository =
            new PostgresPaymentRepository(System.getenv("PAYMENT_DATABASE_URL"), null);
        var client = HttpClient.newHttpClient()) {
      var server = Main.start(new Config(":" + port, true), repository);
      String host = "http://127.0.0.1:" + port;
      String api = host + "/v1/payments";
      String create = api + "/intents";
      try {
        assertEquals(200, send(client, "GET", host + "/ready", ""));
        assertEquals(405, send(client, "GET", create, ""));
        assertEquals(404, send(client, "GET", api + "/invalid", ""));
        String missing = api + "/" + UUID.randomUUID();
        assertEquals(404, send(client, "GET", missing, ""));
        assertEquals(405, send(client, "POST", missing, ""));
        assertEquals(413, send(client, "POST", create, "x".repeat(8193)));
        for (String body :
            new String[] {
              "",
              "null",
              "{",
              "[]",
              "{}",
              "{\"paymentId\":12}",
              "{\"paymentId\":{}}",
              "{\"paymentId\":\" \"}",
              "{\"paymentId\":\"" + "x".repeat(101) + "\"}",
              "{\"paymentId\":\"x\"}",
              "{\"paymentId\":\"x\",\"currency\":\"usd\"}",
              "{\"paymentId\":\"x\",\"currency\":\"USD\"}",
              "{\"paymentId\":\"x\",\"currency\":\"USD\",\"amountMinor\":1,\"bookingId\":\"x\"}",
              "{\"paymentId\":\"x\",\"currency\":\"USD\",\"amountMinor\":1,\"bookingId\":\"x\",\"customerUserId\":\"y\"}"
            }) {
          assertEquals(400, send(client, "POST", create, body), body);
        }

        for (String value : new String[] {"{}", "\"1\"", "1.2", "0", "9007199254740992", "1"}) {
          assertEquals(
              400,
              send(
                  client,
                  "POST",
                  create,
                  "{\"paymentId\":\"x\",\"currency\":\"USD\",\"amountMinor\":" + value + "}"));
        }
        repository.dataSource().close();
        // A database call would return 503. Reject aliases before any lookup or write.
        String shortId = "1-1-1-1-1";
        assertEquals(404, send(client, "GET", api + "/" + shortId, ""));
        String valid = "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE";
        String template =
            """
            {"paymentId":"%s","bookingId":"%s","customerUserId":"%s","currency":"USD","amountMinor":1}
            """;
        for (String payload :
            new String[] {
              template.formatted(shortId, valid, valid),
              template.formatted(valid, shortId, valid),
              template.formatted(valid, valid, shortId)
            }) {
          assertEquals(400, postWithKey(client, create, payload));
        }
        assertEquals(503, postWithKey(client, create, template.formatted(valid, valid, valid)));

        assertEquals(503, send(client, "GET", host + "/ready", ""));
        assertEquals(503, send(client, "GET", missing, ""));
      } finally {
        server.stop(0);
      }
    }
  }
}
