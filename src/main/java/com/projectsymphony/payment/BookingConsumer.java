package com.projectsymphony.payment;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.logging.Logger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/** One record at a time. Never advance an offset beyond an uncommitted database operation. */
final class BookingConsumer implements AutoCloseable {
  private static final Logger LOG = Logger.getLogger(BookingConsumer.class.getName());
  private final KafkaConsumer<String, String> consumer;
  private final EventPublisher dead;
  private final PaymentSaga saga;
  private final Thread worker;
  private volatile boolean stopping;

  static void validatePrefix(String prefix) {
    if (!prefix.matches("[a-zA-Z0-9._-]{0,180}")) {
      throw new IllegalArgumentException("Invalid topic prefix");
    }
  }

  BookingConsumer(String brokers, String prefix, PaymentSaga saga) {
    validatePrefix(prefix);
    this.saga = saga;
    String group = prefix + "ps.payment.v1.saga";
    consumer =
        new KafkaConsumer<>(
            Map.of(
                "bootstrap.servers",
                brokers,
                "group.id",
                group,
                "enable.auto.commit",
                false,
                "auto.offset.reset",
                "earliest",
                "max.poll.records",
                1,
                "allow.auto.create.topics",
                false,
                "default.api.timeout.ms",
                10000),
            new StringDeserializer(),
            new StringDeserializer());
    consumer.subscribe(List.of(prefix + "ps.booking.v1"));
    dead = new KafkaPublisher(brokers, group + ".dlq");
    worker = Thread.ofPlatform().daemon().name("payment-booking-consumer").start(this::run);
  }

  private void run() {
    int attempt = 0;
    while (!stopping) {
      try {
        for (var record : consumer.poll(Duration.ofMillis(500))) {
          process(record, saga::accept, dead);
          consumer.commitSync(Duration.ofSeconds(8));
          attempt = 0;
        }
      } catch (org.apache.kafka.common.errors.InterruptException | WakeupException wakeup) {
        if (!stopping) {
          throw wakeup;
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return;
      } catch (SQLException | IOException | KafkaException | IllegalStateException failure) {
        LOG.warning("Payment saga dependency unavailable. Restarting at committed offsets.");
        if (stopping) {
          return;
        }
        // Rejoin after a failed poll, transaction, DLQ acknowledgement or offset commit.
        var topics = List.copyOf(consumer.subscription());
        consumer.unsubscribe();
        consumer.subscribe(topics);
        try {
          Thread.sleep(
              ThreadLocalRandom.current().nextLong(200, 401) * (1L << Math.min(attempt++, 5)));
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  @FunctionalInterface
  interface Handler {
    void accept(BookingEvent event) throws SQLException;
  }

  static void process(ConsumerRecord<String, String> record, Handler handler, EventPublisher dead)
      throws SQLException, IOException, InterruptedException {
    try {
      BookingEvent event = BookingEvent.decode(record.key(), record.value());
      if (event != null) {
        handler.accept(event);
      }
    } catch (IllegalArgumentException | PostgresIdempotencyStore.Conflict invalid) {
      poison(record, dead);
    } catch (SQLException error) {
      if (!"23505".equals(error.getSQLState())) {
        throw error;
      }
      poison(record, dead);
    }
  }

  private static void poison(ConsumerRecord<String, String> record, EventPublisher dead)
      throws IOException, InterruptedException {
    String source = record.topic() + ":" + record.partition() + ":" + record.offset();
    dead.send(
        source, "{\"source\":\"" + source + "\",\"reason\":\"invalid_or_conflicting_event\"}");
    LOG.warning("Rejected booking event at " + source);
  }

  boolean active() {
    return worker.isAlive();
  }

  @Override
  public void close() {
    if (stopping) {
      return;
    }
    stopping = true;
    consumer.wakeup();
    worker.interrupt();
    try {
      worker.join(12000);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
    if (!worker.isAlive()) {
      consumer.close(Duration.ofSeconds(3));
    }
    dead.close();
  }
}
