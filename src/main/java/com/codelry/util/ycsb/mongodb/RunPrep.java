package com.codelry.util.ycsb.mongodb;

import com.codelry.util.ycsb.TestSetup;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.ServerApi;
import com.mongodb.ServerApiVersion;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Indexes;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.conversions.Bson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Scanner;

/**
 * Prepare MongoDB collection for testing.
 */
public final class RunPrep extends TestSetup {

  public static final Logger logger = LoggerFactory.getLogger(RunPrep.class);

  @Override
  public void testSetup(Properties properties) {
    try {
      MongoConfig mongoConfig = new MongoConfig(properties);
      requestConfirmation(mongoConfig);
      prepareCollection(mongoConfig);
    } catch (Exception e) {
      logger.error(e.getMessage(), e);
      System.exit(1);
    }
  }

  public void requestConfirmation(MongoConfig mongoConfig) {
    if (System.getProperty("ycsb.run.confirm") != null
        || mongoConfig.getConfirmationResponse().equals("yes")) {
      return;
    }

    Scanner scanner = new Scanner(System.in);

    logger.info("WARNING: This will drop and recreate collection {} in database {}.",
        mongoConfig.getCollection(), mongoConfig.getDatabase());
    logger.info("Proceed with benchmark run? (y/n): ");
    String response = scanner.nextLine().toLowerCase();

    if (response.equals("y") || response.equals("yes")) {
      System.setProperty("ycsb.run.confirm", "true");
      scanner.close();
    } else {
      logger.warn("Benchmark run cancelled.");
      System.exit(0);
    }
  }

  public static void prepareCollection(MongoConfig mongoConfig) {
    ServerApi serverApi = ServerApi.builder()
        .version(ServerApiVersion.V1)
        .build();

    MongoClientSettings settings = MongoClientSettings.builder()
        .applyConnectionString(new ConnectionString(mongoConfig.getMongodbUrl()))
        .serverApi(serverApi)
        .build();

    try (MongoClient mongoClient = MongoClients.create(settings)) {
      MongoDatabase database = mongoClient.getDatabase(mongoConfig.getDatabase());
      String collection = mongoConfig.getCollection();

      logger.info("Dropping collection {} if it exists", collection);
      database.getCollection(collection).drop();

      logger.info("Creating collection {}", collection);
      database.createCollection(collection);

      if (mongoConfig.isSharded()) {
        String collectionReference = String.format("%s.%s", mongoConfig.getDatabase(), collection);
        Bson command = new BsonDocument("shardCollection", new BsonString(collectionReference))
            .append("key", new BsonDocument("_id", new BsonInt64(1)));
        mongoClient.getDatabase("admin").runCommand(command);
        String indexResult = database.getCollection(collection).createIndex(Indexes.hashed("_id"));
        logger.info("Enabled sharding on collection {} (index {})", collection, indexResult);
      }
    } catch (Exception e) {
      logger.error("MongoDB collection preparation failed: {}", e.getMessage(), e);
      System.exit(1);
    }
  }

  public RunPrep() {
    super();
  }
}
