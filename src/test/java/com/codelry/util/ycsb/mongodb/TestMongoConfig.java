package com.codelry.util.ycsb.mongodb;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestMongoConfig {

  @AfterEach
  void clearModeProperty() {
    System.clearProperty(MongoConfig.MONGODB_MODE);
  }

  @Test
  void defaultModeIsNative() {
    MongoConfig config = new MongoConfig(new Properties());
    assertEquals(MongoConfig.MONGODB_MODE_NATIVE, config.getMode());
    assertTrue(config.isNativeMode());
    assertFalse(config.isStandardMode());
  }

  @Test
  void standardModeFromProperties() {
    Properties properties = new Properties();
    properties.setProperty(MongoConfig.MONGODB_MODE, "standard");
    MongoConfig config = new MongoConfig(properties);
    assertEquals(MongoConfig.MONGODB_MODE_STANDARD, config.getMode());
    assertTrue(config.isStandardMode());
    assertFalse(config.isNativeMode());
  }

  @Test
  void modeIsCaseInsensitive() {
    Properties properties = new Properties();
    properties.setProperty(MongoConfig.MONGODB_MODE, "STANDARD");
    assertEquals(MongoConfig.MONGODB_MODE_STANDARD, new MongoConfig(properties).getMode());
  }

  @Test
  void invalidModeIsRejected() {
    Properties properties = new Properties();
    properties.setProperty(MongoConfig.MONGODB_MODE, "cluster");
    assertThrows(IllegalArgumentException.class, () -> new MongoConfig(properties));
  }
}
