package com.projectsymphony.payment;

import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

public final class SimulatedPaymentGatewayAdapter
    implements PaymentProvider, PaymentProvider.Reversal {
  private final boolean approve;
  private final long latencyMillis;
  private final double failureRate;

  public SimulatedPaymentGatewayAdapter(boolean approve) {
    this(approve, 0, 0);
  }

  public SimulatedPaymentGatewayAdapter(boolean approve, long latencyMillis, double failureRate) {
    if (latencyMillis < 0
        || latencyMillis > 30_000
        || !Double.isFinite(failureRate)
        || failureRate < 0
        || failureRate > 1) {
      throw new IllegalArgumentException("simulator latency/failure rate out of range");
    }
    this.approve = approve;
    this.latencyMillis = latencyMillis;
    this.failureRate = failureRate;
  }

  @Override
  public String voidAuthorization(String paymentId) {
    return "void-" + Objects.requireNonNull(paymentId);
  }

  @Override
  public Authorization authorize(AuthorizationRequest request) {
    Objects.requireNonNull(request);
    if (request.paymentId() == null || request.paymentId().isBlank()) {
      throw new IllegalArgumentException("paymentId is required");
    }
    if (request.amountMinor() <= 0
        || request.currency() == null
        || !PaymentCurrencies.CODES.contains(request.currency())) {
      throw new IllegalArgumentException("amount and ISO currency are required");
    }
    if (latencyMillis > 0) {
      try {
        TimeUnit.MILLISECONDS.sleep(latencyMillis);
      } catch (InterruptedException exception) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("simulated provider call interrupted", exception);
      }
    }
    if (ThreadLocalRandom.current().nextDouble() < failureRate) {
      throw new IllegalStateException("simulated provider unavailable");
    }
    return new Authorization("sim-" + request.paymentId(), approve);
  }
}
