package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

abstract class PaymentProviderContract {
  protected abstract PaymentProvider provider();

  @Test
  void authorizationHasStableReferenceAndConfiguredOutcome() {
    var result =
        provider().authorize(new PaymentProvider.AuthorizationRequest("pay-42", 1250, "USD"));
    assertEquals("sim-pay-42", result.providerReference());
    assertTrue(result.approved());
  }

  @Test
  void rejectsInvalidAmount() {
    assertThrows(
        IllegalArgumentException.class,
        () -> provider().authorize(new PaymentProvider.AuthorizationRequest("pay-42", 0, "USD")));
  }
}
