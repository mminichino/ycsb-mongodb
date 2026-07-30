package com.codelry.util.ycsb.mongodb;

import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class TestRunClean extends MongoDbTest {

  @Test
  void runTestClean() {
    Properties properties = new Properties();

    assertDoesNotThrow(() ->
        new RunClean().testClean(properties)
    );
  }
}
