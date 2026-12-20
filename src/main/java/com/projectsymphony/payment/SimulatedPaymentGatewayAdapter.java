package com.projectsymphony.payment;

import java.util.Objects;

public final class SimulatedPaymentGatewayAdapter implements PaymentProvider {
  private final boolean approve;

  public SimulatedPaymentGatewayAdapter(boolean approve) {
    this.approve = approve;
  }

  @Override
  public Authorization authorize(AuthorizationRequest request) {
    Objects.requireNonNull(request);
    if (request.paymentId() == null || request.paymentId().isBlank()) {
      throw new IllegalArgumentException("paymentId is required");
    }
    if (request.amountMinor() <= 0
        || request.currency() == null
        || !request.currency().matches("[A-Z]{3}")) {
      throw new IllegalArgumentException("amount and ISO currency are required");
    }
    return new Authorization("sim-" + request.paymentId(), approve);
  }
}
