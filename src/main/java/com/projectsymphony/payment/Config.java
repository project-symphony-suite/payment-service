package com.projectsymphony.payment;

public record Config(
    String httpAddress,
    boolean simulatorApproval,
    long simulatorLatencyMs,
    double simulatorFailureRate) {
  public Config(String httpAddress, boolean simulatorApproval) {
    this(httpAddress, simulatorApproval, 0, 0);
  }

  public Config {
    if (httpAddress == null || !httpAddress.matches(":[0-9]{1,5}")) {
      throw new IllegalArgumentException("HTTP_ADDR must be :port");
    }
    int port = Integer.parseInt(httpAddress.substring(1));
    if (port < 1 || port > 65535) {
      throw new IllegalArgumentException("HTTP_ADDR port is out of range");
    }
    if (simulatorLatencyMs < 0
        || simulatorLatencyMs > 30_000
        || !Double.isFinite(simulatorFailureRate)
        || simulatorFailureRate < 0
        || simulatorFailureRate > 1) {
      throw new IllegalArgumentException("simulator latency/failure rate out of range");
    }
  }

  static boolean parseApproval(String value) {
    if ("true".equalsIgnoreCase(value)) {
      return true;
    }
    if ("false".equalsIgnoreCase(value)) {
      return false;
    }
    throw new IllegalArgumentException("SIMULATOR_APPROVE must be true or false");
  }

  public static Config fromEnvironment() {
    String address = System.getenv().getOrDefault("HTTP_ADDR", ":8080");
    return new Config(
        address,
        parseApproval(System.getenv().getOrDefault("SIMULATOR_APPROVE", "true")),
        Long.parseLong(System.getenv().getOrDefault("SIMULATOR_LATENCY_MS", "0")),
        Double.parseDouble(System.getenv().getOrDefault("SIMULATOR_FAILURE_RATE", "0")));
  }
}
