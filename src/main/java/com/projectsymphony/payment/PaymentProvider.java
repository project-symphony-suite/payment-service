package com.projectsymphony.payment;

public interface PaymentProvider {
  Authorization authorize(AuthorizationRequest request);

  record AuthorizationRequest(String paymentId, long amountMinor, String currency) {}

  record Authorization(String providerReference, boolean approved) {}
}
