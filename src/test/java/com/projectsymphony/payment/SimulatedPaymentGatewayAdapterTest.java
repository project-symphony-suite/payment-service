package com.projectsymphony.payment;

final class SimulatedPaymentGatewayAdapterTest extends PaymentProviderContract {
  @Override
  protected PaymentProvider provider() {
    return new SimulatedPaymentGatewayAdapter(true);
  }
}
