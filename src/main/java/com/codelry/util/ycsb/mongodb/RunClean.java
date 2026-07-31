package com.codelry.util.ycsb.mongodb;

import com.codelry.util.ycsb.TestCleanup;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Clean up MongoDB collection after testing.
 */
public final class RunClean extends TestCleanup {

  public static final Logger logger = LoggerFactory.getLogger(RunClean.class);

  @Override
  public void testClean(Properties properties) {
    try {
      dropCollection(properties);
    } catch (Exception e) {
      logger.error("Error: {}", String.valueOf(e));
      e.printStackTrace(System.err);
      System.exit(1);
    }
  }

  public static void dropCollection(Properties properties) {
    MongoConfig mongoConfig = new MongoConfig(properties);

    try (MongoClient mongoClient = mongoConfig.getMongoClient()) {
      MongoDatabase database = mongoConfig.getMongoDatabase(mongoClient);
      MongoCollection<Document> collection = database.getCollection(mongoConfig.getCollection());
      logger.info("Dropping collection {}", mongoConfig.getCollection());
      collection.drop();
    } catch (Exception e) {
      logger.error("Error dropping collection: {}", e.getMessage(), e);
      System.exit(1);
    }
  }

  public RunClean() {
    super();
  }
}
