package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class BookingEventValidationTest {
  private static final UUID ID = UUID.randomUUID();
  private static final String KEY = ID.toString();

  private static JsonObject event(String type, int revision) {
    return JsonParser.parseString(
            BookingEventTest.envelope(ID, UUID.randomUUID(), UUID.randomUUID(), type, revision))
        .getAsJsonObject();
  }

  private static void reject(String raw) {
    assertThrows(IllegalArgumentException.class, () -> BookingEvent.decode(KEY, raw));
  }

  @Test
  void rejectsMalformedWireData() {
    for (String raw : List.of("", "null", "{", " ".repeat(65537))) {
      reject(raw);
    }
    var original = event("booking.created", 1);
    original.addProperty("causation_id", KEY);
    assertNotNull(BookingEvent.decode(KEY, original.toString()));
    for (String name : original.keySet()) {
      var copy = original.deepCopy();
      copy.add(name, JsonParser.parseString("null"));
      reject(copy.toString());
      copy.remove(name);
      if (!name.equals("causation_id")) {
        reject(copy.toString());
      }
    }
    for (String name :
        List.of("producer", "aggregate_type", "occurred_at", "event_type", "causation_id")) {
      var copy = original.deepCopy();
      copy.addProperty(name, "invalid");
      reject(copy.toString());
    }
    var mismatch = original.deepCopy();
    mismatch.addProperty("correlation_id", UUID.randomUUID().toString());
    reject(mismatch.toString());
    original.addProperty("event_version", 2);
    reject(original.toString());
    original.addProperty("event_version", 1);
    original.addProperty("event_id", "1-1-1-1-1");
    reject(original.toString());
    original.addProperty("event_id", 42);
    reject(original.toString());
  }

  @Test
  void rejectsInvalidAmountsAndMismatchedIdentifiers() {
    var original = event("booking.created", 1);
    for (String amount : List.of("null", "0", "-1", "1.5", "9007199254740992", "\"2\"")) {
      var copy = original.deepCopy();
      copy.getAsJsonObject("payload").add("amount_minor", JsonParser.parseString(amount));
      reject(copy.toString());
    }
    original.getAsJsonObject("payload").addProperty("currency", "usd");
    reject(original.toString());
    var mismatch = event("booking.created", 1);
    mismatch.getAsJsonObject("payload").addProperty("booking_id", UUID.randomUUID().toString());
    reject(mismatch.toString());
  }

  @Test
  void distinguishesLegacyFromPartialSagaData() {
    var created = event("booking.created", 1);
    var payload = created.getAsJsonObject("payload");
    for (String name : List.of("payment_id", "currency", "amount_minor", "expires_at")) {
      rejectAfterRemoval(created, payload, name);
    }
    assertNull(BookingEvent.decode(KEY, created.toString()));
    for (String type : List.of("booking.cancelled", "booking.expired", "booking.confirmed")) {
      reject(event(type, 1).toString());
      var terminal = event(type, 2);
      var decoded = BookingEvent.decode(KEY, terminal.toString());
      if (type.equals("booking.confirmed")) {
        assertNull(decoded);
      } else {
        assertNotNull(decoded);
      }
      terminal.getAsJsonObject("payload").remove("payment_id");
      if (type.equals("booking.cancelled")) {
        assertNull(BookingEvent.decode(KEY, terminal.toString()));
      } else {
        reject(terminal.toString());
      }
    }
    reject(event("booking.created", 2).toString());
    reject(event("booking.cancelled", 4).toString());
    var cancelled = event("booking.cancelled", 3);
    assertNotNull(BookingEvent.decode(KEY, cancelled.toString()));
    cancelled.getAsJsonObject("payload").remove("payment_id");
    reject(cancelled.toString());
  }

  private static void rejectAfterRemoval(JsonObject created, JsonObject payload, String name) {
    payload.remove(name);
    if (!name.equals("expires_at")) {
      reject(created.toString());
    }
  }
}
