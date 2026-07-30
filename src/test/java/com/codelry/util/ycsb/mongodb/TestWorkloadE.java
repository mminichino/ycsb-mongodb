package com.codelry.util.ycsb.mongodb;

import com.codelry.util.ycsb.RunBenchmark;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class TestWorkloadE extends MongoDbTest {

  @Test
  void runWorkloadE() {
    assertDoesNotThrow(() ->
        RunBenchmark.main(new String[] { "-w", "e" })
    );
  }
}
