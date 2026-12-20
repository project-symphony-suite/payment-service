package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

final class ConfigTest {
  @Test
  void rejectsInvalidAddress() {
    assertThrows(IllegalArgumentException.class, () -> new Config(":70000", true));
  }
}
