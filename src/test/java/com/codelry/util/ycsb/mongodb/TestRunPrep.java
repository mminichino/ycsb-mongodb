package com.codelry.util.ycsb.mongodb;

import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class TestRunPrep extends MongoDbTest {

  @Test
  void runCreateCollection() {
    Properties properties = new Properties();

    assertDoesNotThrow(() ->
        new RunPrep().testSetup(properties)
    );
  }
}
