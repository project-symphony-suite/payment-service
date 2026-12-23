package com.projectsymphony.payment;

interface EventPublisher extends AutoCloseable {
  void send(String key, String envelope) throws InterruptedException, java.io.IOException;

  @Override
  default void close() {}
}
