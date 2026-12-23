package com.projectsymphony.payment;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/** PostgreSQL adapter for simulated payment intents and their authorization ledger entries. */
final class PostgresPaymentRepository implements AutoCloseable {
  private final PostgresIdempotencyStore operations;
  private final boolean sagaMode;

  PostgresPaymentRepository(String databaseUrl, @Nullable String redisUrl) {
    this(databaseUrl, redisUrl, false);
  }

  PostgresPaymentRepository(String databaseUrl, @Nullable String redisUrl, boolean sagaMode) {
    this.sagaMode = sagaMode;
    operations = new PostgresIdempotencyStore(databaseUrl, redisUrl);
  }

  PostgresIdempotencyStore.Result authorize(
      String key,
      UUID paymentId,
      UUID bookingId,
      UUID customerId,
      long amount,
      String currency,
      PaymentProvider provider)
      throws SQLException {
    String request = paymentId + "|" + bookingId + "|" + customerId + "|" + amount + "|" + currency;
    return operations.execute(
        key,
        request,
        connection -> {
          lockBooking(connection, bookingId);
          var existing = lookup(connection, bookingId, paymentId, customerId, amount, currency);
          if (existing != null) {
            return existing;
          }
          if (sagaMode || key.startsWith("saga:")) {
            throw new PostgresIdempotencyStore.Conflict();
          }
          try (var check =
              connection.prepareStatement("SELECT 1 FROM payment_sagas WHERE booking_id=?")) {
            check.setObject(1, bookingId);
            try (var rows = check.executeQuery()) {
              if (rows.next()) {
                throw new PostgresIdempotencyStore.Conflict();
              }
            }
          }
          return createIntent(
              connection, key, paymentId, bookingId, customerId, amount, currency, provider);
        });
  }

  static void lockBooking(Connection connection, UUID bookingId) throws SQLException {
    try (var lock =
        connection.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 6))")) {
      lock.setString(1, bookingId.toString());
      lock.execute();
    }
  }

  static PostgresIdempotencyStore.@Nullable Result lookup(
      Connection connection,
      UUID bookingId,
      UUID paymentId,
      UUID customerId,
      long amount,
      String currency)
      throws SQLException {
    PostgresIdempotencyStore.@Nullable Result result;
    try (var q =
        connection.prepareStatement(
            """
      SELECT i.id,i.customer_user_id,i.amount_minor,i.currency,i.status,t.provider_reference
      FROM payment_intents i LEFT JOIN payment_transactions t ON t.payment_intent_id=i.id AND t.operation='AUTHORIZE'
      WHERE i.booking_id=? ORDER BY i.created_at DESC LIMIT 1
      """)) {
      q.setObject(1, bookingId);
      try (var row = q.executeQuery()) {
        if (!row.next()) {
          result = null;
        } else {
          if (!paymentId.equals(row.getObject(1))
              || !customerId.equals(row.getObject(2))
              || row.getLong(3) != amount
              || !currency.equals(row.getString(4))
              || !("AUTHORIZED".equals(row.getString(5)) || "FAILED".equals(row.getString(5)))
              || row.getString(6) == null) {
            throw new PostgresIdempotencyStore.Conflict();
          }
          boolean approved = "AUTHORIZED".equals(row.getString(5));
          result =
              new PostgresIdempotencyStore.Result(
                  approved ? 201 : 402,
                  json(
                      paymentId,
                      amount,
                      currency,
                      approved ? "authorized" : "declined",
                      row.getString(6)));
        }
      }
    }
    return result;
  }

  static PostgresIdempotencyStore.Result createIntent(
      Connection connection,
      String key,
      UUID paymentId,
      UUID bookingId,
      UUID customerId,
      long amount,
      String currency,
      PaymentProvider provider)
      throws SQLException {
    try (PreparedStatement insert =
        connection.prepareStatement(
            """
          INSERT INTO payment_intents
            (id, booking_id, customer_user_id, amount_minor, currency, idempotency_key)
          VALUES (?, ?, ?, ?, ?, ?)
          """)) {
      insert.setObject(1, paymentId);
      insert.setObject(2, bookingId);
      insert.setObject(3, customerId);
      insert.setLong(4, amount);
      insert.setString(5, currency);
      insert.setString(6, key);
      insert.executeUpdate();
    }
    var authorization =
        provider.authorize(
            new PaymentProvider.AuthorizationRequest(paymentId.toString(), amount, currency));
    String status = authorization.approved() ? "AUTHORIZED" : "FAILED";
    try (PreparedStatement update =
        connection.prepareStatement(
            "UPDATE payment_intents SET status = ?, updated_at = now() WHERE id = ?")) {
      update.setString(1, status);
      update.setObject(2, paymentId);
      update.executeUpdate();
    }
    UUID transactionId;
    try (PreparedStatement insert =
        connection.prepareStatement(
            """
          INSERT INTO payment_transactions
            (payment_intent_id, operation, status, amount_minor, provider_name, provider_reference)
          VALUES (?, 'AUTHORIZE', ?, ?, 'simulated', ?) RETURNING id
          """)) {
      insert.setObject(1, paymentId);
      insert.setString(2, authorization.approved() ? "SUCCEEDED" : "FAILED");
      insert.setLong(3, amount);
      insert.setString(4, authorization.providerReference());
      try (ResultSet rows = insert.executeQuery()) {
        if (!rows.next()) {
          throw new SQLException("Missing transaction identifier");
        }
        transactionId = rows.getObject(1, UUID.class);
      }
    }
    if (authorization.approved()) {
      try (PreparedStatement insert =
          connection.prepareStatement(
              """
            INSERT INTO ledger_entries
              (payment_intent_id, transaction_id, entry_type, amount_minor, currency)
            VALUES (?, ?, 'AUTHORIZATION', ?, ?)
            """)) {
        insert.setObject(1, paymentId);
        insert.setObject(2, transactionId);
        insert.setLong(3, amount);
        insert.setString(4, currency);
        insert.executeUpdate();
      }
    }
    return new PostgresIdempotencyStore.Result(
        authorization.approved() ? 201 : 402,
        json(
            paymentId,
            amount,
            currency,
            authorization.approved() ? "authorized" : "declined",
            authorization.providerReference()));
  }

  PostgresIdempotencyStore.Result find(UUID id) throws SQLException {
    PostgresIdempotencyStore.Result result;
    try (Connection connection = operations.dataSource().getConnection();
        PreparedStatement query =
            connection.prepareStatement(
                """
            SELECT i.amount_minor, i.currency, i.status, t.provider_reference
            FROM payment_intents i
            JOIN payment_transactions t ON t.payment_intent_id = i.id AND t.operation = 'AUTHORIZE'
            WHERE i.id = ? ORDER BY t.created_at DESC LIMIT 1
            """)) {
      query.setObject(1, id);
      try (ResultSet rows = query.executeQuery()) {
        if (!rows.next()) {
          result = new PostgresIdempotencyStore.Result(404, "{\"error\":\"payment_not_found\"}");
        } else {
          String status =
              switch (rows.getString(3)) {
                case "AUTHORIZED" -> "authorized";
                case "CANCELLED" -> "cancelled";
                default -> "declined";
              };
          result =
              new PostgresIdempotencyStore.Result(
                  200,
                  json(id, rows.getLong(1), rows.getString(2).trim(), status, rows.getString(4)));
        }
      }
    }
    return result;
  }

  boolean ready() {
    try (Connection connection = operations.dataSource().getConnection()) {
      return connection.isValid(1);
    } catch (SQLException exception) {
      return false;
    }
  }

  com.zaxxer.hikari.HikariDataSource dataSource() {
    return operations.dataSource();
  }

  private static String json(
      UUID id, long amount, String currency, String status, String reference) {
    String escaped = reference.replace("\\", "\\\\").replace("\"", "\\\"");
    return "{\"id\":\""
        + id
        + "\",\"amountMinor\":"
        + amount
        + ",\"currency\":\""
        + currency
        + "\",\"status\":\""
        + status
        + "\",\"providerReference\":\""
        + escaped
        + "\"}";
  }

  @Override
  public void close() {
    operations.close();
  }
}
