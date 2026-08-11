package com.codelry.util.ycsb.mongodb;

import java.io.IOException;
import java.io.InputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MongoDB connection and test configuration.
 */
public class MongoConfig {

  private static final Logger logger = LoggerFactory.getLogger(MongoConfig.class);

  public static final String PROPERTY_FILE = "db.properties";

  public static final String MONGODB_URL = "mongodb.url";
  public static final String MONGODB_HOST = "mongodb.host";
  public static final String MONGODB_PORT = "mongodb.port";
  public static final String MONGODB_DATABASE = "mongodb.database";
  public static final String MONGODB_COLLECTION = "mongodb.collection";
  public static final String MONGODB_WRITE_CONCERN = "mongodb.writeConcern";
  public static final String MONGODB_READ_PREFERENCE = "mongodb.readPreference";
  public static final String MONGODB_SHARDED = "mongodb.sharded";
  public static final String MONGODB_USERNAME = "mongodb.username";
  public static final String MONGODB_PASSWORD = "mongodb.password";
  public static final String MONGODB_DEBUG = "mongodb.debug";
  public static final String MONGODB_TLS = "mongodb.tls";
  public static final String MONGODB_TLS_VERIFY = "mongodb.tls.verify";
  public static final String MONGODB_SRV = "mongodb.srv";
  public static final String MONGODB_REPLICA_SET = "mongodb.replicaSet";
  public static final String MONGODB_READ_FALLBACK_PRIMARY = "mongodb.read.fallbackPrimary";
  public static final String MONGODB_MODE = "mongodb.mode";
  public static final String MONGODB_MODE_NATIVE = "native";
  public static final String MONGODB_MODE_STANDARD = "standard";
  public static final String MONGODB_MODE_DEFAULT = MONGODB_MODE_NATIVE;
  public static final String RETRY_WRITES = "retryWrites";
  public static final String TEST_CONFIRMATION_RESPONSE = "test.confirmation.response";

  private final String host;
  private final int port;
  private final String database;
  private final String collection;
  private final String writeConcern;
  private final String readPreference;
  private final boolean sharded;
  private final boolean debug;
  private final boolean tls;
  private final boolean tlsVerify;
  private final boolean srv;
  private final String replicaSet;
  private final boolean retryWrites;
  private final boolean readFallbackPrimary;
  private final String mode;
  private final String username;
  private final String password;
  private final String confirmationResponse;
  private final String mongodbUrl;
  private final Properties properties;

  public MongoConfig() {
    this(new Properties());
  }

  public MongoConfig(Properties overrides) {
    Properties loaded = loadPropertyFile();
    loaded.putAll(overrides);

    String urlEnv = System.getenv("MONGODB_URL");
    String hostEnv = System.getenv("MONGODB_HOST");
    String portEnv = System.getenv("MONGODB_PORT");
    String databaseEnv = System.getenv("MONGODB_DATABASE");
    String collectionEnv = System.getenv("MONGODB_COLLECTION");
    String usernameEnv = System.getenv("MONGODB_USERNAME");
    String passwordEnv = System.getenv("MONGODB_PASSWORD");

    String urlOverride = firstNonEmpty(
        System.getProperty(MONGODB_URL),
        urlEnv,
        loaded.getProperty(MONGODB_URL, ""));

    String resolvedHost = firstNonEmpty(
        System.getProperty(MONGODB_HOST),
        hostEnv,
        loaded.getProperty(MONGODB_HOST, "localhost"));
    int resolvedPort = Integer.parseInt(firstNonEmpty(
        System.getProperty(MONGODB_PORT),
        portEnv,
        loaded.getProperty(MONGODB_PORT, "27017")));
    String resolvedUsername = firstNonEmpty(
        System.getProperty(MONGODB_USERNAME),
        usernameEnv,
        loaded.getProperty(MONGODB_USERNAME, ""));
    String resolvedPassword = firstNonEmpty(
        System.getProperty(MONGODB_PASSWORD),
        passwordEnv,
        loaded.getProperty(MONGODB_PASSWORD, ""));
    boolean resolvedSrv = Boolean.parseBoolean(loaded.getProperty(MONGODB_SRV, "false"));

    if (!urlOverride.isEmpty()) {
      ConnectionString connectionString = new ConnectionString(urlOverride);
      if (!connectionString.getHosts().isEmpty()) {
        resolvedHost = String.join(",", connectionString.getHosts());
      }
      resolvedSrv = urlOverride.startsWith("mongodb+srv://");
      if (connectionString.getUsername() != null) {
        resolvedUsername = connectionString.getUsername();
      }
      if (connectionString.getPassword() != null) {
        resolvedPassword = new String(connectionString.getPassword());
      }
    }

    this.host = resolvedHost;
    this.port = resolvedPort;
    this.srv = resolvedSrv;
    this.username = resolvedUsername;
    this.password = resolvedPassword;
    this.database = firstNonEmpty(
        System.getProperty(MONGODB_DATABASE),
        databaseEnv,
        loaded.getProperty(MONGODB_DATABASE, "ycsb"));
    this.collection = firstNonEmpty(
        System.getProperty(MONGODB_COLLECTION),
        collectionEnv,
        loaded.getProperty(MONGODB_COLLECTION, "usertable"));
    this.writeConcern = loaded.getProperty(MONGODB_WRITE_CONCERN, "acknowledged");
    this.readPreference = loaded.getProperty(MONGODB_READ_PREFERENCE, "secondaryPreferred");
    this.sharded = Boolean.parseBoolean(loaded.getProperty(MONGODB_SHARDED, "false"));
    this.debug = Boolean.parseBoolean(loaded.getProperty(MONGODB_DEBUG, "false"));
    this.tls = Boolean.parseBoolean(loaded.getProperty(MONGODB_TLS, "false"));
    this.tlsVerify = Boolean.parseBoolean(loaded.getProperty(MONGODB_TLS_VERIFY, "true"));
    this.replicaSet = loaded.getProperty(MONGODB_REPLICA_SET, "");
    this.retryWrites = Boolean.parseBoolean(loaded.getProperty(RETRY_WRITES, "false"));
    this.readFallbackPrimary = Boolean.parseBoolean(
        loaded.getProperty(MONGODB_READ_FALLBACK_PRIMARY, "false"));
    this.mode = resolveMode(firstNonEmpty(
        System.getProperty(MONGODB_MODE),
        loaded.getProperty(MONGODB_MODE, MONGODB_MODE_DEFAULT)));
    this.confirmationResponse = loaded.getProperty(TEST_CONFIRMATION_RESPONSE);
    this.mongodbUrl = buildMongodbUrl();

    this.properties = new Properties();
    this.properties.putAll(loaded);
    this.properties.setProperty(MONGODB_HOST, this.host);
    this.properties.setProperty(MONGODB_PORT, Integer.toString(this.port));
    this.properties.setProperty(MONGODB_URL, this.mongodbUrl);
    this.properties.setProperty(MONGODB_DATABASE, this.database);
    this.properties.setProperty(MONGODB_COLLECTION, this.collection);
    this.properties.setProperty(MONGODB_WRITE_CONCERN, this.writeConcern);
    this.properties.setProperty(MONGODB_READ_PREFERENCE, this.readPreference);
    this.properties.setProperty(MONGODB_SHARDED, Boolean.toString(this.sharded));
    this.properties.setProperty(MONGODB_DEBUG, Boolean.toString(this.debug));
    this.properties.setProperty(MONGODB_TLS, Boolean.toString(this.tls));
    this.properties.setProperty(MONGODB_TLS_VERIFY, Boolean.toString(this.tlsVerify));
    this.properties.setProperty(MONGODB_SRV, Boolean.toString(this.srv));
    this.properties.setProperty(RETRY_WRITES, Boolean.toString(this.retryWrites));
    this.properties.setProperty(MONGODB_READ_FALLBACK_PRIMARY,
        Boolean.toString(this.readFallbackPrimary));
    this.properties.setProperty(MONGODB_MODE, this.mode);
    if (this.replicaSet != null && !this.replicaSet.isEmpty()) {
      this.properties.setProperty(MONGODB_REPLICA_SET, this.replicaSet);
    }
    if (this.username != null && !this.username.isEmpty()) {
      this.properties.setProperty(MONGODB_USERNAME, this.username);
    }
    if (!this.password.isEmpty()) {
      this.properties.setProperty(MONGODB_PASSWORD, this.password);
    }

    if (this.debug) {
      enableDebugLogging();
    }
  }

  /**
   * Build a MongoDB connection URI from configured parameters.
   */
  String buildMongodbUrl() {
    StringBuilder url = new StringBuilder();
    url.append(srv ? "mongodb+srv://" : "mongodb://");

    if (username != null && !username.isEmpty()) {
      url.append(encode(username));
      if (password != null && !password.isEmpty()) {
        url.append(':').append(encode(password));
      }
      url.append('@');
    }

    if (srv) {
      url.append(host.split(",")[0].trim().replaceAll(":\\d+$", ""));
    } else {
      url.append(formatHosts(host, port));
    }

    List<String> options = new ArrayList<>();
    if (tls) {
      options.add("tls=true");
    }
    if (replicaSet != null && !replicaSet.isEmpty()) {
      options.add("replicaSet=" + encode(replicaSet));
    }
    options.add("readPreference=" + toConnectionStringReadPreference(readPreference));
    options.add("retryWrites=" + retryWrites);

    url.append("/?").append(String.join("&", options));
    return url.toString();
  }

  private static String formatHosts(String host, int port) {
    String[] hosts = host.split(",");
    StringBuilder formatted = new StringBuilder();
    for (int i = 0; i < hosts.length; i++) {
      if (i > 0) {
        formatted.append(',');
      }
      String entry = hosts[i].trim();
      if (entry.contains(":")) {
        formatted.append(entry);
      } else {
        formatted.append(entry).append(':').append(port);
      }
    }
    return formatted.toString();
  }

  private static String encode(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
  }

  /**
   * Normalize {@code mongodb.mode} to {@code native} or {@code standard}.
   */
  static String resolveMode(String value) {
    String normalized = value == null ? "" : value.trim().toLowerCase();
    if (normalized.isEmpty()) {
      return MONGODB_MODE_DEFAULT;
    }
    if (MONGODB_MODE_NATIVE.equals(normalized) || MONGODB_MODE_STANDARD.equals(normalized)) {
      return normalized;
    }
    throw new IllegalArgumentException(
        "Invalid mongodb.mode: '" + value + "'. Must be [ native | standard ]");
  }

  /**
   * Normalize property values (including underscore forms) to connection-string camelCase.
   */
  static String toConnectionStringReadPreference(String value) {
    String normalized = value == null ? "" : value.trim();
    return switch (normalized.toLowerCase()) {
      case "primary" -> "primary";
      case "primarypreferred", "primary_preferred" -> "primaryPreferred";
      case "secondary" -> "secondary";
      case "secondarypreferred", "secondary_preferred" -> "secondaryPreferred";
      case "nearest" -> "nearest";
      default -> normalized.isEmpty() ? "secondaryPreferred" : normalized;
    };
  }

  /**
   * Override log4j2.properties levels so DEBUG output reaches configured appenders.
   */
  static void enableDebugLogging() {
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    Configuration configuration = context.getConfiguration();
    LoggerConfig rootConfig = configuration.getRootLogger();
    rootConfig.setLevel(Level.DEBUG);

    Appender console = configuration.getAppender("CONSOLE");
    if (console != null) {
      rootConfig.removeAppender("CONSOLE");
      rootConfig.addAppender(console, Level.DEBUG, null);
    }
    Appender file = configuration.getAppender("FILE");
    if (file != null) {
      rootConfig.removeAppender("FILE");
      rootConfig.addAppender(file, Level.DEBUG, null);
    }

    Configurator.setLevel("org.mongodb", Level.DEBUG);
    context.updateLoggers();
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

  public String getHost() {
    return host;
  }

  public int getPort() {
    return port;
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

  public WriteConcern resolveWriteConcern() {
    return switch (writeConcern.toLowerCase()) {
      case "unacknowledged" -> WriteConcern.UNACKNOWLEDGED;
      case "acknowledged" -> WriteConcern.ACKNOWLEDGED;
      case "journaled" -> WriteConcern.JOURNALED;
      case "replica_acknowledged" -> WriteConcern.W2;
      case "majority" -> WriteConcern.MAJORITY;
      default -> throw new IllegalArgumentException(
          "Invalid writeConcern: '" + writeConcern
              + "'. Must be [ unacknowledged | acknowledged | journaled | replica_acknowledged | majority ]");
    };
  }

  public String getReadPreference() {
    return readPreference;
  }

  public ReadPreference resolveReadPreference() {
    return switch (toConnectionStringReadPreference(readPreference)) {
      case "primary" -> ReadPreference.primary();
      case "primaryPreferred" -> ReadPreference.primaryPreferred();
      case "secondary" -> ReadPreference.secondary();
      case "nearest" -> ReadPreference.nearest();
      default -> ReadPreference.secondaryPreferred();
    };
  }

  public boolean isSharded() {
    return sharded;
  }

  public boolean isDebug() {
    return debug;
  }

  public boolean isTls() {
    return tls;
  }

  public boolean isTlsVerify() {
    return tlsVerify;
  }

  public boolean isSrv() {
    return srv;
  }

  public String getReplicaSet() {
    return replicaSet;
  }

  public boolean isRetryWrites() {
    return retryWrites;
  }

  public boolean isReadFallbackPrimary() {
    return readFallbackPrimary;
  }

  public String getMode() {
    return mode;
  }

  public boolean isNativeMode() {
    return MONGODB_MODE_NATIVE.equals(mode);
  }

  public boolean isStandardMode() {
    return MONGODB_MODE_STANDARD.equals(mode);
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

  /**
   * Build {@link MongoClientSettings} from configured parameters.
   */
  public MongoClientSettings getMongoClientSettings() {
    return mongoClientSettingsBuilder().build();
  }

  /**
   * Settings builder with connection string, write concern, read preference, and TLS applied.
   */
  public MongoClientSettings.Builder mongoClientSettingsBuilder() {
    MongoClientSettings.Builder builder = MongoClientSettings.builder()
        .applyConnectionString(new ConnectionString(mongodbUrl))
        .writeConcern(resolveWriteConcern())
        .readPreference(resolveReadPreference());

    if (tls) {
      builder.applyToSslSettings(ssl -> {
        ssl.enabled(true);
        if (!tlsVerify) {
          ssl.invalidHostNameAllowed(true);
          ssl.context(createTrustAllSslContext());
        }
      });
    }

    return builder;
  }

  /**
   * Create a new {@link MongoClient} from configured settings.
   */
  public MongoClient getMongoClient() {
    return MongoClients.create(getMongoClientSettings());
  }

  /**
   * Resolve the configured database from an existing client.
   */
  public MongoDatabase getMongoDatabase(MongoClient mongoClient) {
    return mongoClient.getDatabase(database);
  }

  private static SSLContext createTrustAllSslContext() {
    TrustManager[] trustAllCerts = new TrustManager[]{
        new X509TrustManager() {
          @Override
          public void checkClientTrusted(X509Certificate[] chain, String authType) {
          }

          @Override
          public void checkServerTrusted(X509Certificate[] chain, String authType) {
          }

          @Override
          public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
          }
        }
    };

    try {
      SSLContext sslContext = SSLContext.getInstance("TLS");
      sslContext.init(null, trustAllCerts, new SecureRandom());
      return sslContext;
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("Failed to create trust-all SSL context", e);
    }
  }

  @Override
  public String toString() {
    return mongodbUrl + " -> " + database + "." + collection;
  }
}
