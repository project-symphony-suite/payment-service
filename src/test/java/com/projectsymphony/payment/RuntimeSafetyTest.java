package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

final class RuntimeSafetyTest {

  @Test
  void invalidInfrastructureFailsFast() {
    Config.fromEnvironment();
    assertNull(OutboxRelay.start(null, null));
    assertNull(OutboxRelay.start(null, " "));
    assertThrows(IllegalArgumentException.class, () -> OutboxRelay.start(null, "localhost:9092"));
    assertThrows(IllegalArgumentException.class, () -> new PostgresIdempotencyStore("", null, 0));
    for (String url :
        new String[] {
          "mysql://host/db", "postgres://host/db", "postgres://user@host/", "postgres:///db"
        }) {
      assertThrows(IllegalArgumentException.class, () -> new PostgresIdempotencyStore(url, null));
    }

    for (String addr : new String[] {"bad", ":0", ":65536"}) {
      assertThrows(IllegalArgumentException.class, () -> new Config(addr, true));
    }
    for (long latency : new long[] {-1, 30001}) {
      assertThrows(IllegalArgumentException.class, () -> new Config(":80", true, latency, 0));
      assertThrows(
          IllegalArgumentException.class,
          () -> new SimulatedPaymentGatewayAdapter(true, latency, 0));
    }
    for (double rate : new double[] {-1, 2, Double.NaN}) {
      assertThrows(IllegalArgumentException.class, () -> new Config(":80", true, 0, rate));
      assertThrows(
          IllegalArgumentException.class, () -> new SimulatedPaymentGatewayAdapter(true, 0, rate));
    }
  }

  @Test
  void preservesCancellation() {
    var adapter = new SimulatedPaymentGatewayAdapter(true, 1, 0);
    var request = new PaymentProvider.AuthorizationRequest("id", 1, "USD");
    Thread.currentThread().interrupt();
    try {
      assertThrows(IllegalStateException.class, () -> adapter.authorize(request));
    } finally {
      assertTrue(Thread.interrupted());
    }
    assertTrue(adapter.authorize(request).approved());
    assertThrows(
        IllegalStateException.class,
        () -> new SimulatedPaymentGatewayAdapter(true, 0, 1).authorize(request));
  }
}
