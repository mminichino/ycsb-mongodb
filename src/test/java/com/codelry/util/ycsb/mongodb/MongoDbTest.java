package com.codelry.util.ycsb.mongodb;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

public abstract class MongoDbTest {

  protected MongoDBContainer mongo;

  @BeforeEach
  void startMongo() {
    mongo = new MongoDBContainer(DockerImageName.parse("mongo:8.0"));
    mongo.start();
    System.setProperty(MongoConfig.MONGODB_URL, mongo.getConnectionString());
  }

  @AfterEach
  void stopMongo() {
    System.clearProperty(MongoConfig.MONGODB_URL);
    if (mongo != null) {
      mongo.stop();
      mongo = null;
    }
  }
}
