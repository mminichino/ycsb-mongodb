package com.codelry.util.ycsb.mongodb;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MongoDB connection and test configuration.
 */
public class MongoConfig {

  private static final Logger logger = LoggerFactory.getLogger(MongoConfig.class);

  public static final String PROPERTY_FILE = "db.properties";

  public static final String MONGODB_URL = "mongodb.url";
  public static final String MONGODB_DATABASE = "mongodb.database";
  public static final String MONGODB_COLLECTION = "mongodb.collection";
  public static final String MONGODB_WRITE_CONCERN = "mongodb.writeConcern";
  public static final String MONGODB_READ_PREFERENCE = "mongodb.readPreference";
  public static final String MONGODB_SHARDED = "mongodb.sharded";
  public static final String MONGODB_USERNAME = "mongodb.username";
  public static final String MONGODB_PASSWORD = "mongodb.password";
  public static final String TEST_CONFIRMATION_RESPONSE = "test.confirmation.response";

  private final String mongodbUrl;
  private final String database;
  private final String collection;
  private final String writeConcern;
  private final String readPreference;
  private final boolean sharded;
  private final String username;
  private final String password;
  private final String confirmationResponse;
  private final Properties properties;

  public MongoConfig() {
    this(new Properties());
  }

  public MongoConfig(Properties overrides) {
    Properties loaded = loadPropertyFile();
    loaded.putAll(overrides);

    String urlEnv = System.getenv("MONGODB_URL");
    String databaseEnv = System.getenv("MONGODB_DATABASE");
    String collectionEnv = System.getenv("MONGODB_COLLECTION");
    String usernameEnv = System.getenv("MONGODB_USERNAME");
    String passwordEnv = System.getenv("MONGODB_PASSWORD");

    this.mongodbUrl = firstNonEmpty(
        System.getProperty(MONGODB_URL),
        urlEnv,
        loaded.getProperty(MONGODB_URL, "mongodb://localhost:27017"));
    this.database = firstNonEmpty(
        System.getProperty(MONGODB_DATABASE),
        databaseEnv,
        loaded.getProperty(MONGODB_DATABASE, "ycsb"));
    this.collection = firstNonEmpty(
        System.getProperty(MONGODB_COLLECTION),
        collectionEnv,
        loaded.getProperty(MONGODB_COLLECTION, "usertable"));
    this.writeConcern = loaded.getProperty(MONGODB_WRITE_CONCERN, "acknowledged");
    this.readPreference = loaded.getProperty(MONGODB_READ_PREFERENCE, "primary");
    this.sharded = Boolean.parseBoolean(loaded.getProperty(MONGODB_SHARDED, "false"));
    this.username = firstNonEmpty(
        System.getProperty(MONGODB_USERNAME),
        usernameEnv,
        loaded.getProperty(MONGODB_USERNAME, ""));
    this.password = firstNonEmpty(
        System.getProperty(MONGODB_PASSWORD),
        passwordEnv,
        loaded.getProperty(MONGODB_PASSWORD, ""));
    this.confirmationResponse = loaded.getProperty(TEST_CONFIRMATION_RESPONSE);

    this.properties = new Properties();
    this.properties.putAll(loaded);
    this.properties.setProperty(MONGODB_URL, this.mongodbUrl);
    this.properties.setProperty(MONGODB_DATABASE, this.database);
    this.properties.setProperty(MONGODB_COLLECTION, this.collection);
    this.properties.setProperty(MONGODB_WRITE_CONCERN, this.writeConcern);
    this.properties.setProperty(MONGODB_READ_PREFERENCE, this.readPreference);
    this.properties.setProperty(MONGODB_SHARDED, Boolean.toString(this.sharded));
    if (this.username != null && !this.username.isEmpty()) {
      this.properties.setProperty(MONGODB_USERNAME, this.username);
    }
    if (this.password != null && !this.password.isEmpty()) {
      this.properties.setProperty(MONGODB_PASSWORD, this.password);
    }
  }

  private static String firstNonEmpty(String... values) {
    for (String value : values) {
      if (value != null && !value.isEmpty()) {
        return value;
      }
    }
    return "";
  }

  private Properties loadPropertyFile() {
    ClassLoader classloader = Thread.currentThread().getContextClassLoader();
    if (classloader == null) {
      classloader = MongoConfig.class.getClassLoader();
    }
    Properties properties = new Properties();

    try (InputStream in = classloader.getResourceAsStream(PROPERTY_FILE)) {
      if (in != null) {
        logger.debug("Loading properties from resource {}", PROPERTY_FILE);
        properties.load(in);
      } else {
        logger.warn("Resource {} not found on classpath", PROPERTY_FILE);
      }
    } catch (IOException e) {
      logger.error("Error loading properties: {}", e.getMessage(), e);
      System.exit(1);
    }

    return properties;
  }

  public Properties asProperties() {
    Properties copy = new Properties();
    copy.putAll(properties);
    return copy;
  }

  public String getMongodbUrl() {
    return mongodbUrl;
  }

  public String getDatabase() {
    return database;
  }

  public String getCollection() {
    return collection;
  }

  public String getWriteConcern() {
    return writeConcern;
  }

  public String getReadPreference() {
    return readPreference;
  }

  public boolean isSharded() {
    return sharded;
  }

  public String getUsername() {
    return username;
  }

  public String getPassword() {
    return password;
  }

  public String getConfirmationResponse() {
    return confirmationResponse != null ? confirmationResponse : "no";
  }

  @Override
  public String toString() {
    return mongodbUrl + "/" + database + "." + collection;
  }
}
