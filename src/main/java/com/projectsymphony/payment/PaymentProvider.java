package com.projectsymphony.payment;

public interface PaymentProvider {
  Authorization authorize(AuthorizationRequest request);

  interface Reversal {
    String voidAuthorization(String paymentId);
  }

  record AuthorizationRequest(String paymentId, long amountMinor, String currency) {}

  record Authorization(String providerReference, boolean approved) {}
}
