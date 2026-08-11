package com.codelry.util.ycsb.mongodb;

import com.codelry.util.ycsb.RunBenchmark;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class TestWorkloadAStandard extends MongoDbTest {

  @BeforeEach
  void enableStandardMode() {
    System.setProperty(MongoConfig.MONGODB_MODE, MongoConfig.MONGODB_MODE_STANDARD);
  }

  @AfterEach
  void clearStandardMode() {
    System.clearProperty(MongoConfig.MONGODB_MODE);
  }

  @Test
  void runWorkloadA() {
    assertDoesNotThrow(() ->
        RunBenchmark.main(new String[]{"-w", "a"})
    );
  }
}
