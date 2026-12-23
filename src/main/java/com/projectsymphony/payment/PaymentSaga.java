package com.projectsymphony.payment;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import javax.sql.DataSource;

/** Persist the inbox, provider simulator result, ledger and outbox in one local transaction. */
final class PaymentSaga {
  private final DataSource pool;
  private final PaymentProvider provider;
  private final PaymentProvider.Reversal reversal;

  PaymentSaga(DataSource pool, PaymentProvider provider, PaymentProvider.Reversal reversal) {
    this.pool = pool;
    this.provider = provider;
    this.reversal = reversal;
  }

  void accept(BookingEvent event) throws SQLException {
    try (var connection = pool.getConnection()) {
      connection.setAutoCommit(false);
      try {
        PostgresPaymentRepository.lockBooking(connection, event.bookingId());
        boolean closed = bind(connection, event);
        if (reserve(connection, event) && !closed) {
          if (event.type().equals("booking.created")) {
            if (PostgresPaymentRepository.lookup(
                    connection,
                    event.bookingId(),
                    event.paymentId(),
                    event.customerId(),
                    event.amount(),
                    java.util.Objects.requireNonNull(event.currency()))
                == null) {
              if (!java.util.Objects.requireNonNull(event.expiresAt()).isAfter(Instant.now())) {
                closeBooking(connection, event);
              } else {
                PostgresPaymentRepository.createIntent(
                    connection,
                    "saga:" + event.bookingId(),
                    event.paymentId(),
                    event.bookingId(),
                    event.customerId(),
                    event.amount(),
                    java.util.Objects.requireNonNull(event.currency()),
                    provider);
              }
            }
          } else {
            closeBooking(connection, event);
          }
        }
        connection.commit();
      } catch (SQLException | RuntimeException error) {
        connection.rollback();
        throw error;
      }
    }
  }

  private static boolean bind(Connection c, BookingEvent event) throws SQLException {
    try (var insert =
        c.prepareStatement(
            "INSERT INTO payment_sagas (booking_id,payment_id,customer_user_id) VALUES (?,?,?) ON CONFLICT (booking_id) DO NOTHING")) {
      insert.setObject(1, event.bookingId());
      insert.setObject(2, event.paymentId());
      insert.setObject(3, event.customerId());
      insert.executeUpdate();
    }
    try (var check =
        c.prepareStatement(
            "SELECT closed FROM payment_sagas WHERE booking_id=? AND payment_id=? AND customer_user_id=?")) {
      check.setObject(1, event.bookingId());
      check.setObject(2, event.paymentId());
      check.setObject(3, event.customerId());
      try (var rows = check.executeQuery()) {
        if (!rows.next()) {
          throw new PostgresIdempotencyStore.Conflict();
        }
        return rows.getBoolean(1);
      }
    }
  }

  private static boolean reserve(Connection c, BookingEvent event) throws SQLException {
    boolean reserved;
    try (var insert =
        c.prepareStatement(
            "INSERT INTO payment_inbox (event_id, booking_id, event_type) VALUES (?,?,?) ON CONFLICT DO NOTHING")) {
      insert.setObject(1, event.eventId());
      insert.setObject(2, event.bookingId());
      insert.setString(3, event.type());
      reserved = insert.executeUpdate() == 1;
    }
    if (reserved) {
      return true;
    }
    try (var query =
        c.prepareStatement(
            "SELECT 1 FROM payment_inbox WHERE event_id=? AND booking_id=? AND event_type=?")) {
      query.setObject(1, event.eventId());
      query.setObject(2, event.bookingId());
      query.setString(3, event.type());
      try (var rows = query.executeQuery()) {
        if (!rows.next()) {
          throw new PostgresIdempotencyStore.Conflict();
        }
      }
    }
    return false;
  }

  private void closeBooking(Connection c, BookingEvent event) throws SQLException {
    try (var close =
        c.prepareStatement("UPDATE payment_sagas SET closed=true WHERE booking_id=?")) {
      close.setObject(1, event.bookingId());
      close.executeUpdate();
    }
    try (var update =
        c.prepareStatement(
            """
        UPDATE payment_intents SET status='CANCELLED', updated_at=clock_timestamp()
        WHERE id=? AND booking_id=? AND customer_user_id=? AND status='AUTHORIZED' RETURNING amount_minor,currency
        """)) {
      update.setObject(1, event.paymentId());
      update.setObject(2, event.bookingId());
      update.setObject(3, event.customerId());
      try (var rows = update.executeQuery()) {
        if (rows.next()) {
          long amount = rows.getLong(1);
          String currency = rows.getString(2);
          String reference = reversal.voidAuthorization(event.paymentId().toString());
          try (var adjustment =
              c.prepareStatement(
                  """
          WITH reversal AS (
            INSERT INTO payment_transactions(payment_intent_id,operation,status,amount_minor,provider_name,provider_reference)
            VALUES (?,'VOID','SUCCEEDED',?,'simulated',?) RETURNING payment_intent_id,id,amount_minor
          )
          INSERT INTO ledger_entries(payment_intent_id,transaction_id,entry_type,amount_minor,currency)
          SELECT payment_intent_id,id,'ADJUSTMENT',-amount_minor,? FROM reversal
          """)) {
            adjustment.setObject(1, event.paymentId());
            adjustment.setLong(2, amount);
            adjustment.setString(3, reference);
            adjustment.setString(4, currency);
            adjustment.executeUpdate();
          }
        }
      }
    }
  }
}
