package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

final class PaymentSagaIT {
  private final UUID booking = UUID.randomUUID(),
      payment = UUID.randomUUID(),
      user = UUID.randomUUID();
  private final PostgresPaymentRepository repository =
      new PostgresPaymentRepository(System.getenv("PAYMENT_DATABASE_URL"), null, true);
  private final AtomicInteger calls = new AtomicInteger();
  private final SimulatedPaymentGatewayAdapter simulator = new SimulatedPaymentGatewayAdapter(true);
  private final PaymentSaga saga =
      new PaymentSaga(
          repository.dataSource(),
          r -> {
            calls.incrementAndGet();
            return simulator.authorize(r);
          },
          simulator);

  private BookingEvent event(String type, @org.jspecify.annotations.Nullable Instant deadline) {
    return new BookingEvent(UUID.randomUUID(), type, booking, user, payment, 1250, "USD", deadline);
  }

  private long count(String sql) throws Exception {
    try (var c = repository.dataSource().getConnection();
        var q = c.prepareStatement(sql)) {
      q.setObject(1, payment);
      try (var r = q.executeQuery()) {
        r.next();
        return r.getLong(1);
      }
    }
  }

  @AfterEach
  void cleanup() throws Exception {
    try (repository;
        var c = repository.dataSource().getConnection()) {
      for (String sql :
          List.of(
              "DELETE FROM payment_outbox WHERE aggregate_id=?",
              "DELETE FROM ledger_entries WHERE payment_intent_id=?",
              "DELETE FROM payment_transactions WHERE payment_intent_id=?",
              "DELETE FROM payment_intents WHERE id=?",
              "DELETE FROM payment_inbox WHERE booking_id=?",
              "DELETE FROM payment_sagas WHERE booking_id=?",
              "DELETE FROM idempotency_records WHERE idempotency_key=?")) {
        try (var q = c.prepareStatement(sql)) {
          q.setObject(
              1,
              sql.contains("idempotency")
                  ? booking.toString()
                  : sql.contains("booking_id") ? booking : payment);
          q.executeUpdate();
        }
      }
    }
  }

  @Test
  void concurrentDeliveryAndLateReplayAreSafe() throws Exception {
    var creation = event("booking.created", Instant.now().plusSeconds(60));
    assertThrows(
        PostgresIdempotencyStore.Conflict.class,
        () ->
            repository.authorize(
                booking.toString(), payment, booking, user, 1250, "USD", simulator));
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      var tasks =
          java.util.stream.IntStream.range(0, 8)
              .mapToObj(
                  i ->
                      executor.submit(
                          () -> {
                            saga.accept(creation);
                            return null;
                          }))
              .toList();
      for (var f : tasks) {
        f.get(10, TimeUnit.SECONDS);
      }
    }
    saga.accept(event("booking.created", Instant.EPOCH));
    assertEquals(1, calls.get());
    assertTrue(repository.find(payment).body().contains("authorized"));
    assertEquals(
        201,
        repository
            .authorize(booking.toString(), payment, booking, user, 1250, "USD", simulator)
            .status());
    assertThrows(
        PostgresIdempotencyStore.Conflict.class,
        () ->
            repository.authorize(
                "other-" + booking, UUID.randomUUID(), booking, user, 1250, "USD", simulator));
    assertEquals(1, count("SELECT count(*) FROM payment_outbox WHERE aggregate_id=?"));
    var cancel = event("booking.cancelled", null);
    saga.accept(cancel);
    saga.accept(cancel);
    saga.accept(event("booking.expired", null));
    saga.accept(event("booking.created", Instant.now().plusSeconds(60)));
    assertTrue(repository.find(payment).body().contains("cancelled"));
    assertThrows(
        PostgresIdempotencyStore.Conflict.class,
        () ->
            repository.authorize(
                "closed-" + booking, payment, booking, user, 1250, "USD", simulator));
    assertEquals(1, calls.get());
    assertEquals(
        0, count("SELECT sum(amount_minor) FROM ledger_entries WHERE payment_intent_id=?"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM payment_transactions WHERE operation='VOID' AND payment_intent_id=?"));
    assertEquals(
        1,
        count(
            "SELECT count(*) FROM payment_outbox WHERE event_type='payment.voided' AND aggregate_id=?"));
  }

  @Test
  void expiredBeforeCreationBlocksAuthorization() throws Exception {
    var expired = event("booking.expired", null);
    saga.accept(expired);
    var wrongCustomer =
        new BookingEvent(
            UUID.randomUUID(),
            "booking.expired",
            booking,
            UUID.randomUUID(),
            payment,
            0,
            null,
            null);
    var changedType =
        new BookingEvent(
            expired.eventId(), "booking.cancelled", booking, user, payment, 0, null, null);
    for (var conflict : List.of(wrongCustomer, changedType)) {
      assertThrows(PostgresIdempotencyStore.Conflict.class, () -> saga.accept(conflict));
    }
    saga.accept(event("booking.created", Instant.now().plusSeconds(60)));
    assertEquals(0, calls.get());
    assertEquals(404, repository.find(payment).status());
  }

  @Test
  void staleCreationSkipsAuthorization() throws Exception {
    saga.accept(event("booking.created", Instant.EPOCH));
    try (var standalone =
        new PostgresPaymentRepository(System.getenv("PAYMENT_DATABASE_URL"), null)) {
      for (String key : List.of("saga:" + booking, "manual-" + booking)) {
        assertThrows(
            PostgresIdempotencyStore.Conflict.class,
            () -> standalone.authorize(key, payment, booking, user, 1250, "USD", simulator));
      }
    }
    assertEquals(0, calls.get());
    assertEquals(404, repository.find(payment).status());
  }

  @Test
  void realKafkaRetriesAndQuarantinesPoison() throws Exception {
    String broker = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    String prefix = "test." + UUID.randomUUID() + ".",
        source = prefix + "ps.booking.v1",
        dlq = prefix + "ps.payment.v1.saga.dlq";
    var unstable =
        new PaymentSaga(
            repository.dataSource(),
            req -> {
              if (calls.incrementAndGet() == 1) {
                throw new IllegalStateException("unavailable");
              }
              return simulator.authorize(req);
            },
            simulator);
    try (var admin = Admin.create(Map.of("bootstrap.servers", broker))) {
      admin
          .createTopics(
              List.of(new NewTopic(source, 1, (short) 1), new NewTopic(dlq, 1, (short) 1)))
          .all()
          .get(20, TimeUnit.SECONDS);
      try (var producer = new KafkaPublisher(broker, source);
          var dead =
              new KafkaConsumer<String, String>(
                  Map.of("bootstrap.servers", broker, "enable.auto.commit", false),
                  new StringDeserializer(),
                  new StringDeserializer());
          var worker = new BookingConsumer(broker, prefix, unstable)) {
        var partitions = List.of(new TopicPartition(dlq, 0));
        dead.assign(partitions);
        dead.seekToBeginning(partitions);
        var creation = BookingEventTest.envelope(booking, payment, user, "booking.created", 1);
        producer.send(booking.toString(), creation.replace("USD", "ZZZ"));
        var invalid = dead.poll(Duration.ofSeconds(45));
        assertEquals(1, invalid.count());
        assertEquals(source + ":0:0", invalid.iterator().next().key());
        assertEquals(0, calls.get());
        PaymentPersistenceIT.assertNoPaymentRows(repository, payment);
        producer.send(booking.toString(), creation);
        producer.send(booking.toString(), creation);
        producer.send(
            booking.toString(),
            BookingEventTest.envelope(booking, payment, user, "booking.expired", 2));
        producer.send(
            booking.toString(),
            BookingEventTest.envelope(booking, payment, user, "booking.confirmed", 2));
        producer.send(booking.toString(), "invalid");
        long limit = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        boolean rejected = false;
        while (!rejected && System.nanoTime() < limit) {
          for (var message : dead.poll(Duration.ofMillis(500))) {
            assertEquals(source + ":0:5", message.key());
            rejected = true;
          }
        }
        assertTrue(worker.active());
        assertTrue(rejected);
        assertEquals(2, calls.get());
        assertEquals(2, count("SELECT count(*) FROM payment_outbox WHERE aggregate_id=?"));
        assertTrue(repository.find(payment).body().contains("cancelled"));
        assertThrows(
            PostgresIdempotencyStore.Conflict.class,
            () ->
                repository.authorize(
                    "closed-" + booking, payment, booking, user, 1250, "USD", simulator));
      } finally {
        admin.deleteTopics(List.of(source, dlq)).all().get(20, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void onlyUniqueViolationsAreQuarantined() throws Exception {
    var record =
        new org.apache.kafka.clients.consumer.ConsumerRecord<>(
            "events",
            2,
            7L,
            booking.toString(),
            BookingEventTest.envelope(booking, payment, user, "booking.created", 1));
    var rejected = new java.util.ArrayList<String>();
    EventPublisher sink = (key, value) -> rejected.add(key);
    var unavailable = new java.sql.SQLException("unavailable", "08006");
    var failure =
        assertThrows(
            java.sql.SQLException.class,
            () ->
                BookingConsumer.process(
                    record,
                    event -> {
                      throw unavailable;
                    },
                    sink));
    assertEquals(unavailable, failure);
    assertTrue(rejected.isEmpty());
    BookingConsumer.process(
        record,
        event -> {
          throw new java.sql.SQLException("duplicate", "23505");
        },
        sink);
    assertEquals(List.of("events:2:7"), rejected);
    assertThrows(
        java.io.IOException.class,
        () ->
            BookingConsumer.process(
                record,
                event -> {
                  throw new PostgresIdempotencyStore.Conflict();
                },
                (k, v) -> {
                  throw new java.io.IOException("no DLQ acknowledgement");
                }));
  }

  @Test
  void failedPublicationIsVisibleToRelay() {
    String broker = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    try (var publisher = new KafkaPublisher(broker, "invalid topic")) {
      assertThrows(java.io.IOException.class, () -> publisher.send("key", "event"));
    }
  }
}
