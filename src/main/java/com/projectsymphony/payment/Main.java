package com.projectsymphony.payment;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

public final class Main {
  private static final Logger LOG = Logger.getLogger(Main.class.getName());

  private Main() {}

  private static final ConcurrentHashMap<String, String> PAYMENTS = new ConcurrentHashMap<>();

  public static void main(String[] args) throws IOException {
    Config config = Config.fromEnvironment();
    HttpServer server = start(config);
    Runtime.getRuntime().addShutdownHook(new Thread(() -> server.stop(1)));
    LOG.info("payment service started");
  }

  static HttpServer start(Config config) throws IOException {
    HttpServer server =
        HttpServer.create(
            new InetSocketAddress(
                config.httpAddress().substring(1).isEmpty()
                    ? 8080
                    : Integer.parseInt(config.httpAddress().substring(1))),
            0);
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/health", exchange -> respond(exchange, 200, "{\"status\":\"ok\"}"));
    server.createContext("/ready", exchange -> respond(exchange, 200, "{\"status\":\"ready\"}"));
    server.createContext(
        "/metrics",
        exchange ->
            respond(exchange, 200, "# TYPE payment_service_up gauge\npayment_service_up 1\n"));
    server.createContext(
        "/v1/payments/intents",
        exchange -> {
          if (!exchange.getRequestMethod().equals("POST")) {
            respond(exchange, 405, "{\"error\":\"method_not_allowed\"}");
            return;
          }
          String body =
              new String(
                  readBounded(exchange.getRequestBody()), java.nio.charset.StandardCharsets.UTF_8);
          String paymentId = jsonString(body, "paymentId");
          String currency = jsonString(body, "currency");
          Long amount = jsonLong(body, "amountMinor");
          if (paymentId == null
              || paymentId.isBlank()
              || paymentId.length() > 100
              || currency == null
              || !currency.matches("[A-Z]{3}")
              || amount == null
              || amount <= 0) {
            respond(exchange, 400, "{\"error\":\"invalid_payment_intent\"}");
            return;
          }
          try {
            var provider =
                new SimulatedPaymentGatewayAdapter(
                    config.simulatorApproval(),
                    config.simulatorLatencyMs(),
                    config.simulatorFailureRate());
            var result =
                provider.authorize(
                    new PaymentProvider.AuthorizationRequest(paymentId, amount, currency));
            String status = result.approved() ? "authorized" : "declined";
            String response =
                "{\"id\":\""
                    + escape(paymentId)
                    + "\",\"amountMinor\":"
                    + amount
                    + ",\"currency\":\""
                    + currency
                    + "\",\"status\":\""
                    + status
                    + "\",\"providerReference\":\""
                    + escape(result.providerReference())
                    + "\"}";
            PAYMENTS.put(paymentId, response);
            respond(exchange, result.approved() ? 201 : 402, response);
          } catch (IllegalStateException exception) {
            respond(exchange, 503, "{\"error\":\"payment_provider_unavailable\"}");
          }
        });
    server.createContext(
        "/v1/payments/",
        exchange -> {
          if (!exchange.getRequestMethod().equals("GET")) {
            respond(exchange, 405, "{\"error\":\"method_not_allowed\"}");
            return;
          }
          String id = exchange.getRequestURI().getPath().substring("/v1/payments/".length());
          String payment = PAYMENTS.get(id);
          respond(
              exchange,
              payment == null ? 404 : 200,
              payment == null ? "{\"error\":\"payment_not_found\"}" : payment);
        });
    server.start();
    return server;
  }

  private static byte[] readBounded(InputStream input) throws IOException {
    byte[] bytes = input.readNBytes(8193);
    if (bytes.length > 8192) {
      throw new IOException("request body too large");
    }
    return bytes;
  }

  private static String jsonString(String body, String key) {
    var matcher =
        java.util.regex.Pattern.compile("\\\"" + key + "\\\"\\s*:\\s*\\\"([^\\\"\\\\]*)\\\"")
            .matcher(body);
    return matcher.find() ? matcher.group(1) : null;
  }

  private static Long jsonLong(String body, String key) {
    var matcher =
        java.util.regex.Pattern.compile("\\\"" + key + "\\\"\\s*:\\s*([0-9]+)").matcher(body);
    try {
      return matcher.find() ? Long.parseLong(matcher.group(1)) : null;
    } catch (NumberFormatException exception) {
      return null;
    }
  }

  private static String escape(String value) {
    return value.replace("\\", "\\\\").replace("\"", "\\\"");
  }

  private static void respond(com.sun.net.httpserver.HttpExchange exchange, int status, String body)
      throws IOException {
    String requestId = exchange.getRequestHeaders().getFirst("X-Request-ID");
    if (requestId == null || !requestId.matches("[A-Za-z0-9._-]{1,128}")) {
      requestId = UUID.randomUUID().toString();
    }
    final String responseRequestId = requestId;
    exchange.getResponseHeaders().set("X-Request-ID", responseRequestId);
    exchange
        .getResponseHeaders()
        .set(
            "Content-Type",
            exchange.getRequestURI().getPath().equals("/metrics")
                ? "text/plain; version=0.0.4; charset=utf-8"
                : "application/json; charset=utf-8");
    byte[] bytes = (body + "\n").getBytes(java.nio.charset.StandardCharsets.UTF_8);
    exchange.sendResponseHeaders(status, bytes.length);
    try (var out = exchange.getResponseBody()) {
      out.write(bytes);
    }
    LOG.info(
        () ->
            "{\"timestamp\":\""
                + Instant.now()
                + "\",\"request_id\":\""
                + responseRequestId
                + "\",\"path\":\""
                + exchange.getRequestURI().getPath()
                + "\",\"status\":"
                + status
                + "}");
  }
}
