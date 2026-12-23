package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class BookingEventTest {
  static String envelope(UUID booking, UUID payment, UUID user, String type, int revision) {
    String extra =
        type.equals("booking.created")
            ? ",\"amount_minor\":1250,\"currency\":\"USD\",\"expires_at\":\""
                + Instant.now().plusSeconds(120)
                + "\""
            : "";
    return """
 {"event_id":"%s","event_type":"%s","event_version":1,"occurred_at":"2026-12-23T00:00:00Z","producer":"booking-service","aggregate_type":"booking","aggregate_id":"%s","correlation_id":"%s","payload":{"booking_id":"%s","property_unit_id":"%s","customer_user_id":"%s","revision":%d,"payment_id":"%s"%s}}
 """
        .formatted(
            UUID.randomUUID(),
            type,
            booking,
            booking,
            booking,
            UUID.randomUUID(),
            user,
            revision,
            payment,
            extra);
  }

  @Test
  void validatesBeforeAuthorization() {
    UUID booking = UUID.randomUUID(), payment = UUID.randomUUID(), user = UUID.randomUUID();
    String json = envelope(booking, payment, user, "booking.created", 1);
    String key = booking.toString();
    assertEquals(
        payment, java.util.Objects.requireNonNull(BookingEvent.decode(key, json)).paymentId());
    assertThrows(IllegalArgumentException.class, () -> BookingEvent.decode("bad", json));
    for (String invalid :
        new String[] {
          null,
          "{}",
          "not-json",
          json.replace("1250", "0"),
          json.replace("1250", "1.1"),
          json.replace("\"amount_minor\"", "\"unknown\""),
          json.replace("USD", "usd"),
          json.replace("\"revision\":1", "\"revision\":2")
        }) {
      assertThrows(IllegalArgumentException.class, () -> BookingEvent.decode(key, invalid));
    }
    assertNull(BookingEvent.decode(key, json.substring(0, json.indexOf(",\"payment_id\"")) + "}}"));
    assertNull(BookingEvent.decode(key, envelope(booking, payment, user, "booking.confirmed", 2)));
    assertEquals(
        "booking.cancelled",
        java.util.Objects.requireNonNull(
                BookingEvent.decode(key, envelope(booking, payment, user, "booking.cancelled", 3)))
            .type());
  }
}
