package com.projectsymphony.payment;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

final class ConfigTest {
  @Test
  void onlyExplicitBooleanValuesConfigureApproval() {
    assertTrue(Config.parseApproval("TRUE"));
    assertFalse(Config.parseApproval("false"));
    for (String value : java.util.List.of("", "ture", "0", "yes", " false ")) {
      assertThrows(IllegalArgumentException.class, () -> Config.parseApproval(value));
    }
  }

  @Test
  void rejectsInvalidAddress() {
    assertThrows(IllegalArgumentException.class, () -> new Config(":70000", true));
  }
}
