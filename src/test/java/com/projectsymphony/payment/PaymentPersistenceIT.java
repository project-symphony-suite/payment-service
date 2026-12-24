package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class PaymentPersistenceIT {
  static void assertNoPaymentRows(PostgresPaymentRepository repository, UUID payment)
      throws Exception {
    try (var connection = repository.dataSource().getConnection();
        var query =
            connection.prepareStatement(
                """
        SELECT id FROM payment_intents WHERE id=?
        UNION ALL SELECT payment_intent_id FROM ledger_entries WHERE payment_intent_id=?
        UNION ALL SELECT aggregate_id FROM payment_outbox WHERE aggregate_id=?
        """)) {
      query.setObject(1, payment);
      query.setObject(2, payment);
      query.setObject(3, payment);
      try (var rows = query.executeQuery()) {
        org.junit.jupiter.api.Assertions.assertFalse(rows.next());
      }
    }
  }

  @Test
  void persistsAndReplaysSimulatedAuthorization() throws Exception {
    String database = System.getenv("PAYMENT_DATABASE_URL");
    String redis = System.getenv("REDIS_URL");
    if (database == null || redis == null) {
      throw new IllegalStateException(
          "Integration test requires PAYMENT_DATABASE_URL and REDIS_URL");
    }
    UUID payment = UUID.randomUUID();
    UUID declined = UUID.randomUUID();
    UUID declinedBooking = UUID.randomUUID();
    UUID booking = UUID.randomUUID();
    UUID customer = UUID.randomUUID();
    String key = "phase4-payment-" + UUID.randomUUID();
    try (var repository = new PostgresPaymentRepository(database, redis)) {
      try {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
          port = socket.getLocalPort();
        }
        var server = Main.start(new Config(":" + port, true), repository);
        try (HttpClient client = HttpClient.newHttpClient()) {
          String body =
              "{\"paymentId\":\""
                  + payment
                  + "\",\"bookingId\":\""
                  + booking
                  + "\",\"customerUserId\":\""
                  + customer
                  + "\",\"amountMinor\":1250,\"currency\":\"USD\"}";
          assertEquals(400, post(client, port, key, body.replace("USD", "ZZZ")).statusCode());
          try (var connection = repository.dataSource().getConnection();
              var query = connection.prepareStatement("SELECT code FROM payment_currencies");
              var rows = query.executeQuery()) {
            var codes = new java.util.HashSet<String>();
            while (rows.next()) {
              codes.add(rows.getString(1));
            }
            assertEquals(PaymentCurrencies.CODES, codes);
          }
          assertNoPaymentRows(repository, payment);
          var first = post(client, port, key, body);
          assertEquals(201, first.statusCode());
          assertTrue(first.body().contains("authorized"));
          assertEquals(first.body(), post(client, port, key, body).body());
          assertEquals(409, post(client, port, key, body.replace("1250", "1300")).statusCode());
          var read =
              client.send(
                  HttpRequest.newBuilder(
                          URI.create("http://127.0.0.1:" + port + "/v1/payments/" + payment))
                      .GET()
                      .build(),
                  HttpResponse.BodyHandlers.ofString());
          assertEquals(200, read.statusCode());
          assertEquals(first.body(), read.body());
          OutboxProbe.rollback(
              repository.dataSource(),
              payment,
              "UPDATE payment_intents SET status='FAILED' WHERE id=?");
          OutboxProbe.verify(repository.dataSource(), payment, booking, "payment.authorized", null);
          assertEquals(
              402,
              repository
                  .authorize(
                      key + "-decline",
                      declined,
                      declinedBooking,
                      customer,
                      1250,
                      "USD",
                      request -> new PaymentProvider.Authorization("test-failure", false))
                  .status());
          assertTrue(repository.find(declined).body().contains("declined"));
          assertEquals(
              409,
              post(
                      client,
                      port,
                      key + "-collision",
                      body.replace(booking.toString(), UUID.randomUUID().toString()))
                  .statusCode());
          try (var conn = repository.dataSource().getConnection()) {
            assertEquals(
                402,
                java.util.Objects.requireNonNull(
                        PostgresPaymentRepository.lookup(
                            conn, declinedBooking, declined, customer, 1250, "USD"))
                    .status());
            for (String mismatch :
                java.util.List.of(
                    body.replace(customer.toString(), UUID.randomUUID().toString()),
                    body.replace("USD", "EUR"),
                    body.replace("1250", "1200"))) {
              assertEquals(409, post(client, port, key + "-different", mismatch).statusCode());
            }
          }
          OutboxProbe.verify(
              repository.dataSource(), declined, declinedBooking, "payment.failed", null);
          try (Connection connection = repository.dataSource().getConnection();
              PreparedStatement query =
                  connection.prepareStatement(
                      "SELECT count(*) FROM ledger_entries WHERE payment_intent_id = ?")) {
            query.setObject(1, payment);
            try (var rows = query.executeQuery()) {
              rows.next();
              assertEquals(1, rows.getInt(1));
            }
          }
        } finally {
          server.stop(0);
        }
      } finally {
        try (Connection connection = repository.dataSource().getConnection()) {
          execute(connection, "DELETE FROM payment_outbox WHERE aggregate_id=?", payment);
          execute(connection, "DELETE FROM payment_outbox WHERE aggregate_id=?", declined);
          execute(
              connection, "DELETE FROM payment_transactions WHERE payment_intent_id=?", declined);
          execute(connection, "DELETE FROM payment_intents WHERE id=?", declined);
          execute(
              connection,
              "DELETE FROM idempotency_records WHERE idempotency_key=?",
              key + "-decline");
          execute(connection, "DELETE FROM ledger_entries WHERE payment_intent_id = ?", payment);
          execute(
              connection, "DELETE FROM payment_transactions WHERE payment_intent_id = ?", payment);
          execute(connection, "DELETE FROM payment_intents WHERE id = ?", payment);
          execute(connection, "DELETE FROM idempotency_records WHERE idempotency_key = ?", key);
        }
      }
    }
  }

  private static void execute(Connection connection, String sql, Object value) throws Exception {
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setObject(1, value);
      statement.executeUpdate();
    }
  }

  private static HttpResponse<String> post(HttpClient client, int port, String key, String body)
      throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/payments/intents"))
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", key)
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.ofString());
  }
}
