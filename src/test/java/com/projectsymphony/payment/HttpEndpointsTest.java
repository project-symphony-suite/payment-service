package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

final class HttpEndpointsTest {
  @Test
  void paymentIntentUsesConfiguredSimulatorAndCanBeRead() throws Exception {
    int port = availablePort();
    HttpServer server = Main.start(new Config(":" + port, true));
    try (HttpClient client = HttpClient.newHttpClient()) {
      HttpRequest create =
          HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/payments/intents"))
              .header("Content-Type", "application/json")
              .POST(
                  HttpRequest.BodyPublishers.ofString(
                      "{\"paymentId\":\"pay-test-01\",\"amountMinor\":1250,\"currency\":\"USD\"}"))
              .build();
      HttpResponse<String> created = client.send(create, HttpResponse.BodyHandlers.ofString());
      assertEquals(201, created.statusCode());
      assertTrue(created.body().contains("authorized"));
      HttpResponse<String> fetched = get(client, port, "/v1/payments/pay-test-01");
      assertEquals(200, fetched.statusCode());
      assertTrue(fetched.body().contains("1250"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void healthAndReadinessIncludeRequestIdsAndMetricsAreExposed() throws Exception {
    int port = availablePort();
    try (HttpClient client = HttpClient.newHttpClient()) {
      HttpServer server = Main.start(new Config(":" + port, true));
      try {
        HttpResponse<String> health = get(client, port, "/health");
        assertEquals(200, health.statusCode());
        assertEquals("{\"status\":\"ok\"}\n", health.body());
        assertTrue(health.headers().firstValue("X-Request-ID").isPresent());
        assertEquals(
            "application/json; charset=utf-8",
            health.headers().firstValue("Content-Type").orElseThrow());

        HttpResponse<String> ready = get(client, port, "/ready");
        assertEquals(200, ready.statusCode());
        assertTrue(ready.body().contains("ready"));

        HttpResponse<String> metrics = get(client, port, "/metrics");
        assertEquals(200, metrics.statusCode());
        assertTrue(metrics.body().contains("payment_service_up 1"));
      } finally {
        server.stop(0);
      }
    }
  }

  private static HttpResponse<String> get(HttpClient client, int port, String path)
      throws IOException, InterruptedException {
    HttpRequest request =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
            .header("X-Request-ID", "test-123")
            .GET()
            .build();
    return client.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private static int availablePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }
}
