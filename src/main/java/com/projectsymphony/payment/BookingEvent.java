package com.projectsymphony.payment;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.Strictness;
import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/** Wire boundary. Historical booking events without saga fields are never chargeable. */
record BookingEvent(
    UUID eventId,
    String type,
    UUID bookingId,
    UUID customerId,
    UUID paymentId,
    long amount,
    @Nullable String currency,
    @Nullable Instant expiresAt) {
  private static final Gson JSON = new GsonBuilder().setStrictness(Strictness.STRICT).create();

  static @Nullable BookingEvent decode(String key, String raw) {
    try {
      if (raw == null || raw.length() > 65536) {
        throw new IllegalArgumentException();
      }
      JsonObject envelope = JSON.fromJson(raw, JsonObject.class);
      if (envelope == null) {
        throw new IllegalArgumentException();
      }
      UUID eventId = id(envelope, "event_id");
      String type = string(envelope, "event_type");
      UUID booking = id(envelope, "aggregate_id");
      if (!booking.toString().equals(key)
          || !booking.equals(id(envelope, "correlation_id"))
          || integer(envelope, "event_version") != 1
          || !string(envelope, "aggregate_type").equals("booking")
          || !string(envelope, "producer").equals("booking-service")) {
        throw new IllegalArgumentException();
      }
      time(envelope, "occurred_at");
      if (envelope.has("causation_id")) {
        id(envelope, "causation_id");
      }
      JsonObject payload = envelope.getAsJsonObject("payload");
      if (payload == null || !booking.equals(id(payload, "booking_id"))) {
        throw new IllegalArgumentException();
      }
      UUID customer = id(payload, "customer_user_id");
      id(payload, "property_unit_id");
      long revision = integer(payload, "revision");
      boolean valid =
          switch (type) {
            case "booking.created" -> revision == 1;
            case "booking.cancelled" -> revision == 2 || revision == 3;
            case "booking.confirmed", "booking.expired" -> revision == 2;
            default -> false;
          };
      if (!valid) {
        throw new IllegalArgumentException();
      }
      if (!payload.has("payment_id")
          && !payload.has("currency")
          && !payload.has("amount_minor")
          && !payload.has("expires_at")
          && (type.equals("booking.created")
              || (type.equals("booking.cancelled") && revision == 2))) {
        return null;
      }
      UUID payment = id(payload, "payment_id");
      if (type.equals("booking.confirmed")) {
        return null;
      }
      if (!type.equals("booking.created")) {
        return new BookingEvent(eventId, type, booking, customer, payment, 0, null, null);
      }
      long amount = integer(payload, "amount_minor");
      String currency = string(payload, "currency");
      if (amount < 1 || amount > 9007199254740991L || !currency.matches("[A-Z]{3}")) {
        throw new IllegalArgumentException();
      }
      return new BookingEvent(
          eventId, type, booking, customer, payment, amount, currency, time(payload, "expires_at"));
    } catch (RuntimeException invalid) {
      throw new IllegalArgumentException("Invalid booking event");
    }
  }

  private static String string(JsonObject o, String name) {
    JsonElement v = o.get(name);
    if (v == null || !v.isJsonPrimitive() || !v.getAsJsonPrimitive().isString()) {
      throw new IllegalArgumentException();
    }
    return v.getAsString();
  }

  private static UUID id(JsonObject o, String name) {
    String text = string(o, name);
    UUID value = UUID.fromString(text);
    if (!value.toString().equalsIgnoreCase(text)) {
      throw new IllegalArgumentException();
    }
    return value;
  }

  private static long integer(JsonObject o, String name) {
    JsonElement v = o.get(name);
    if (v == null || !v.isJsonPrimitive() || !v.getAsJsonPrimitive().isNumber()) {
      throw new IllegalArgumentException();
    }
    return Long.parseLong(v.getAsString());
  }

  private static Instant time(JsonObject o, String name) {
    String value = string(o, name);
    if (!value.endsWith("Z")) {
      throw new IllegalArgumentException();
    }
    return Instant.parse(value);
  }
}
