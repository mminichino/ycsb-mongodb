package com.codelry.util.ycsb.mongodb;

import com.mongodb.AutoEncryptionSettings;
import com.mongodb.ClientEncryptionSettings;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.vault.DataKeyOptions;
import com.mongodb.client.result.UpdateResult;
import com.mongodb.client.vault.ClientEncryption;
import com.mongodb.client.vault.ClientEncryptions;
import com.codelry.util.ycsb.ByteArrayByteIterator;
import com.codelry.util.ycsb.ByteIterator;
import com.codelry.util.ycsb.Status;
import com.codelry.util.ycsb.StringByteIterator;
import com.codelry.util.ycsb.generator.DiscreteGenerator;
import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.UuidRepresentation;
import org.bson.types.Binary;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.Vector;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared MongoDB client lifecycle, document conversion, and YCSB CRUD flow.
 */
abstract class MongoRecordStore implements RecordStore {

  protected static final Logger LOGGER = LoggerFactory.getLogger(MongoRecordStore.class);

  /**
   * Used to include a field in a response.
   */
  protected static final Integer INCLUDE = 1;

  /**
   * Coordinates initialization and cleanup across client threads.
   */
  protected static final Object INIT_COORDINATOR = new Object();

  /**
   * A singleton MongoClient instance.
   */
  protected static MongoClient mongo;

  protected static MongoDatabase db;

  protected static MongoCollection<Document> collection;

  /**
   * The default write concern for the test.
   */
  protected static WriteConcern writeConcern;

  /**
   * The default read preference for the test
   */
  protected static ReadPreference readPreference;

  /**
   * Allow inserting batches to save time during a load
   */
  protected static int BATCHSIZE = 1;
  protected static boolean useUpsert = false;
  protected static final InsertManyOptions INSERT_UNORDERED =
      new InsertManyOptions().ordered(false);
  protected static final UpdateOptions UPDATE_WITH_UPSERT =
      new UpdateOptions().upsert(true);
  protected static final ReplaceOptions REPLACE_WITH_UPSERT =
      new ReplaceOptions().upsert(true);

  protected final List<Document> bulkInserts = new ArrayList<>();
  protected String bulkInsertTable;

  /**
   * The database to access.
   */
  protected static String database;

  /**
   * Count the number of times initialized to tear down on the last {@link #disconnect()}.
   */
  private static final AtomicInteger initCount = new AtomicInteger(0);

  /**
   * Measure of how compressible the data is, compressibility=10 means the data can compress tenfold.
   * The default is 1, which is incompressible
   */
  private static float compressibility = (float) 1.0;

  private static String datatype = "binData";

  private static final String algorithm = "AEAD_AES_256_CBC_HMAC_SHA_512-Random";

  private static boolean isSharded = false;

  enum Encryption {
    UNENCRYPTED,
    FLE,
    QUERYABLE,
  }

  private static Encryption encryptionType = Encryption.UNENCRYPTED;
  private static ArrayList<Long> contentionFactors;
  private static HashMap<String, DiscreteGenerator> discreteFields;

  MongoRecordStore(Properties props, MongoConfig mongoConfig) {
    initCount.incrementAndGet();
    synchronized (INIT_COORDINATOR) {
      if (mongo == null) {
        try {
          initializeClient(props, mongoConfig);
        } catch (RuntimeException e) {
          initCount.decrementAndGet();
          throw e;
        }
      }
    }
  }

  private static void initializeClient(Properties props, MongoConfig mongoConfig) {
    database = mongoConfig.getDatabase();
    String collectionName = mongoConfig.getCollection();
    String url = mongoConfig.getMongodbUrl();

    // Set insert batchsize, default 1 - to be YCSB-original equivalent
    BATCHSIZE = Integer.parseInt(props.getProperty("batchsize", "1"));
    useUpsert = Boolean.parseBoolean(props.getProperty("mongodb.upsert", "false"));

    // allow "string" in addition to "byte" array for data type
    datatype = props.getProperty("datatype", "binData");

    final String compressibilityString = props.getProperty("compressibility", "1");
    compressibility = Float.parseFloat(compressibilityString);

    // Set connection pool to size of ycsb thread pool
    final String maxConnections = props.getProperty("threadcount", "100");

    writeConcern = mongoConfig.resolveWriteConcern();
    readPreference = mongoConfig.resolveReadPreference();
    isSharded = mongoConfig.isSharded();

    // encryption - FLE or Queryable Encryption
    boolean use_fle = Boolean.parseBoolean(props.getProperty("mongodb.fle", "false"));
    boolean use_qe = Boolean.parseBoolean(props.getProperty("mongodb.qe", "false"));
    boolean use_encryption = use_fle || use_qe;

    if (use_fle && use_qe) {
      System.err.println("ERROR: mongodb.fle and mongodb.qe cannot both be true");
      System.exit(1);
    }
    if (use_fle) {
      encryptionType = Encryption.FLE;
    }
    if (use_qe) {
      encryptionType = Encryption.QUERYABLE;
    }

    contentionFactors = parseCommaSeparatedIntegers(props.getProperty("mongodb.contentionFactors", ""), -1);
    discreteFields = createDiscreteFieldsMap(props.getProperty("mongodb.cardinalities", ""));

    MongoClientSettings.Builder settingsBuilder = mongoConfig.mongoClientSettingsBuilder();
    // Need to use a larger connection pool to talk to mongocryptd/keyvault
    if (use_encryption) {
      settingsBuilder.applyToConnectionPoolSettings(builder ->
          builder.maxSize(Integer.parseInt(maxConnections) * 3));
      settingsBuilder.autoEncryptionSettings(
          generateEncryptionSettings(url, collectionName, props));
    } else {
      settingsBuilder.applyToConnectionPoolSettings(builder ->
          builder.maxSize(Integer.parseInt(maxConnections)));
    }

    mongo = MongoClients.create(settingsBuilder.build());
    db = mongoConfig.getMongoDatabase(mongo);
    collection = db.getCollection(collectionName);
    LOGGER.info("mongo connection created to {} (mode={})", mongoConfig.getHost(), mongoConfig.getMode());
    LOGGER.debug("URL: {}", url);
  }

  private static String generateSchema(String keyId, int numFields) {
    StringBuilder schema = new StringBuilder();

    schema.append(
        "{" +
            "  properties: {");

    for (int i = 0; i < numFields; i++) {
      schema.append("    field").append(i).append(": {")
          .append("      encrypt: {")
          .append("        keyId: [{")
          .append("          \"$binary\": {")
          .append("            \"base64\": \"").append(keyId).append("\",")
          .append("            \"subType\": \"04\"")
          .append("          }")
          .append("        }],")
          .append("        bsonType: \"").append(datatype).append("\",")
          .append("        algorithm: \"").append(algorithm).append("\"")
          .append("      }")
          .append("    },");
    }

    schema.append(
        "  }," +
            "  \"bsonType\": \"object\"" +
            "}");

    return schema.toString();
  }

  private static String generateRemoteSchema(String keyId, int numFields) {
    return "{ $jsonSchema : " + generateSchema(keyId, numFields) + "}";
  }

  private static BsonDocument generateEncryptedFieldsDocument(MongoCollection<BsonDocument> keyCollection,
                                                              ClientEncryption clientEncryption, int numFields) {
    ArrayList<BsonDocument> fields = new ArrayList<>();
    for (int i = 0; i < numFields; i++) {
      UUID dataKeyId = getDataKeyOrCreateUUID(keyCollection, clientEncryption);
      BsonDocument queries = new BsonDocument("queryType", new BsonString("equality"));

      if (i < contentionFactors.size() && contentionFactors.get(i) > -1) {
        queries.append("contention", new BsonInt64(contentionFactors.get(i)));
      }
      fields.add(new BsonDocument("path", new BsonString("field" + i))
          .append("keyId", new BsonBinary(dataKeyId))
          .append("bsonType", new BsonString(datatype))
          .append("queries", new BsonArray(List.of(queries))));
    }
    return new BsonDocument("fields", new BsonArray(fields));
  }

  private static synchronized UUID getDataKeyOrCreateUUID(MongoCollection<BsonDocument> keyCollection,
                                                          ClientEncryption clientEncryption) {
    BsonDocument findFilter = new BsonDocument();
    BsonDocument keyDoc = keyCollection.find(findFilter).first();
    if (keyDoc == null) {
      BsonBinary dataKeyId = clientEncryption.createDataKey("local", new DataKeyOptions());
      return dataKeyId.asUuid();
    } else {
      return keyDoc.getBinary("_id").asUuid();
    }
  }

  private static synchronized String getDataKeyOrCreate(MongoCollection<BsonDocument> keyCollection,
                                                        ClientEncryption clientEncryption) {
    UUID dataKeyId = getDataKeyOrCreateUUID(keyCollection, clientEncryption);
    return Base64.getEncoder().encodeToString(UuidUtils.asBytes(dataKeyId));
  }

  private static byte[] overrideDataIfDiscrete(String key, byte[] data) {
    // override the data with a value from discrete set
    // generator.nextString() is read-only with a thread-local random number
    // generator, so there's no need to synchronize this function.
    DiscreteGenerator generator = discreteFields.get(key);
    if (generator != null) {
      byte[] discrete = Objects.requireNonNull(generator.nextString()).getBytes();

      if (discrete.length >= data.length) {
        // do not truncate if discrete value is longer than desired length
        return discrete;
      }

      // extend & pad to desired length
      data = Arrays.copyOf(discrete, data.length);
      Arrays.fill(data, discrete.length, data.length, (byte) 'x');
    }
    return data;
  }

  private static boolean isCollectionCreated(MongoClient client, String dbName, String collName) {
    for (String c : client.getDatabase(dbName).listCollectionNames()) {
      if (c.equals(collName)) {
        return true;
      }
    }
    return false;
  }

  private static AutoEncryptionSettings generateEncryptionSettings(String url, String collName, Properties props) {
    boolean remote_schema = Boolean.parseBoolean(props.getProperty("mongodb.remote_schema", "false"));
    int numFields = Integer.parseInt(props.getProperty("mongodb.numFleFields", "10"));

    boolean useCryptSharedLib = Boolean.parseBoolean(props.getProperty("mongodb.useCryptSharedLib", "false"));
    String cryptSharedLibPath = "";
    if (useCryptSharedLib) {
      cryptSharedLibPath = props.getProperty("mongodb.cryptSharedLibPath", "");
      if (cryptSharedLibPath.isEmpty()) {
        System.err.println("ERROR: mongodb.cryptSharedLibPath must be non-empty if mongodb.useCryptSharedLib is true");
        System.exit(1);
      }
    }

    Map<String, Map<String, Object>> kmsProviders = getStringMapMap();

    // Use the same database, admin is slow
    String keyVaultNamespace = database + ".datakeys";
    String keyVaultUrls = url;
    if (!keyVaultUrls.startsWith("mongodb")) {
      keyVaultUrls = "mongodb://" + keyVaultUrls;
    }

    ClientEncryptionSettings clientEncryptionSettings = ClientEncryptionSettings.builder()
        .keyVaultMongoClientSettings(MongoClientSettings.builder()
            .applyConnectionString(new ConnectionString(keyVaultUrls))
            .readPreference(readPreference)
            .writeConcern(writeConcern)
            .build())
        .keyVaultNamespace(keyVaultNamespace)
        .kmsProviders(kmsProviders)
        .build();

    ClientEncryption clientEncryption = ClientEncryptions.create(clientEncryptionSettings);

    MongoClientSettings clientSettings = MongoClientSettings.builder()
        .applyConnectionString(new ConnectionString(keyVaultUrls))
        .uuidRepresentation(UuidRepresentation.STANDARD).build();

    MongoClient vaultClient = MongoClients.create(clientSettings);

    final MongoCollection<BsonDocument> keyCollection = vaultClient.getDatabase(database)
        .getCollection(keyVaultNamespace, BsonDocument.class);

    String base64DataKeyId = getDataKeyOrCreate(keyCollection, clientEncryption);

    String collNamespace = database + "." + collName;

    Map<String, Object> extraOptions = new HashMap<>();
    extraOptions.put("mongocryptdBypassSpawn", true);
    if (useCryptSharedLib) {
      extraOptions.put("cryptSharedLibRequired", true);
      extraOptions.put("cryptSharedLibPath", cryptSharedLibPath);
    }

    AutoEncryptionSettings.Builder autoEncryptionSettingsBuilder = AutoEncryptionSettings.builder()
        .keyVaultNamespace(keyVaultNamespace)
        .extraOptions(extraOptions)
        .kmsProviders(kmsProviders);

    if (encryptionType == Encryption.FLE) {
      autoEncryptionSettingsBuilder.schemaMap(Collections.singletonMap(collNamespace,
          // Need a schema that references the new data key
          BsonDocument.parse(generateSchema(base64DataKeyId, numFields))));
    } else if (encryptionType == Encryption.QUERYABLE) {
      MongoClient client = MongoClients.create(clientSettings);

      if (!isCollectionCreated(client, database, collName)) {
        CreateCollectionOptions options = new CreateCollectionOptions();
        BsonDocument encryptedFieldsDocument = generateEncryptedFieldsDocument(keyCollection, clientEncryption, numFields);

        autoEncryptionSettingsBuilder.encryptedFieldsMap(
            Collections.singletonMap(collNamespace, encryptedFieldsDocument));

        options.encryptedFields(encryptedFieldsDocument);

        // This creates the encrypted data collection (EDC) and the auxiliary
        // collections, as well as the index on the __safeContent__ field.
        client.getDatabase(database).createCollection(collName, options);

        if (isSharded) {
          BsonDocument enableShardingCmd = new BsonDocument("enableSharding", new BsonString(database));
          client.getDatabase("admin").runCommand(enableShardingCmd);

          BsonDocument shardCollCmd = new BsonDocument("shardCollection", new BsonString(collNamespace))
              .append("key", new BsonDocument("_id", new BsonString("hashed")));
          client.getDatabase("admin").runCommand(shardCollCmd);
        }
      }
      return autoEncryptionSettingsBuilder.build();
    }

    if (remote_schema) {
      MongoClient client = MongoClients.create(keyVaultUrls);
      CreateCollectionOptions options = new CreateCollectionOptions();
      options.getValidationOptions().validator(BsonDocument.parse(generateRemoteSchema(base64DataKeyId, numFields)));
      try {
        client.getDatabase(database).createCollection(collName, options);
      } catch (com.mongodb.MongoCommandException e) {
        if (client.getDatabase(database).getCollection(collName).estimatedDocumentCount() <= 0) {
          LOGGER.error("ERROR: Failed to create collection {} with error", collName, e);
        }
      }
    }

    return autoEncryptionSettingsBuilder.build();
  }

  private static Map<String, Map<String, Object>> getStringMapMap() {
    byte[] localMasterKey = new byte[]{0x77, 0x1f, 0x2d, 0x7d, 0x76, 0x74, 0x39, 0x08, 0x50, 0x0b, 0x61, 0x14,
        0x3a, 0x07, 0x24, 0x7c, 0x37, 0x7b, 0x60, 0x0f, 0x09, 0x11, 0x23, 0x65,
        0x35, 0x01, 0x3a, 0x76, 0x5f, 0x3e, 0x4b, 0x6a, 0x65, 0x77, 0x21, 0x6d,
        0x34, 0x13, 0x24, 0x1b, 0x47, 0x73, 0x21, 0x5d, 0x56, 0x6a, 0x38, 0x30,
        0x6d, 0x5e, 0x79, 0x1b, 0x25, 0x4d, 0x2a, 0x00, 0x7c, 0x0b, 0x65, 0x1d,
        0x70, 0x22, 0x22, 0x61, 0x2e, 0x6a, 0x52, 0x46, 0x6a, 0x43, 0x43, 0x23,
        0x58, 0x21, 0x78, 0x59, 0x64, 0x35, 0x5c, 0x23, 0x00, 0x27, 0x43, 0x7d,
        0x50, 0x13, 0x65, 0x3c, 0x54, 0x1e, 0x74, 0x3c, 0x3b, 0x57, 0x21, 0x1a};

    return Collections.singletonMap("local", Collections.singletonMap("key", localMasterKey));
  }

  private static ArrayList<Long> parseCommaSeparatedIntegers(String toParse, long defaultValue) {
    if (toParse.trim().isEmpty()) {
      return new ArrayList<>();
    }
    // -1 for limit implies that any trailing empty strings are included in the output array
    String[] values = toParse.split(",", -1);
    ArrayList<Long> parsedValues = new ArrayList<>(Collections.nCopies(values.length, defaultValue));
    for (int i = 0; i < values.length; i++) {
      String v = values[i].trim();
      parsedValues.set(i, v.isEmpty() ? defaultValue : Long.parseLong(v));
    }
    return parsedValues;
  }

  private static HashMap<String, DiscreteGenerator> createDiscreteFieldsMap(String cardinalities) {
    ArrayList<Long> parsedCardinalities = parseCommaSeparatedIntegers(cardinalities, 0);
    HashMap<String, DiscreteGenerator> outputMap = new HashMap<>();
    for (int i = 0; i < parsedCardinalities.size(); i++) {
      Long value = parsedCardinalities.get(i);
      if (value <= 0) {
        continue;
      }
      DiscreteGenerator gen = new DiscreteGenerator();
      for (long j = 0; j < value; j++) {
        gen.addValue(1, "value" + j);
      }
      outputMap.put("field" + i, gen);
    }
    return outputMap;
  }

  @Override
  public void disconnect() {
    try {
      flushBulkInserts();
    } catch (Exception e) {
      LOGGER.error("Failed to flush pending inserts during cleanup", e);
    }

    closeThreadResources();

    if (initCount.decrementAndGet() <= 0) {
      synchronized (INIT_COORDINATOR) {
        if (mongo != null) {
          try {
            mongo.close();
          } catch (Exception e1) { /* ignore */ }
          mongo = null;
          db = null;
          collection = null;
        }
      }
    }
  }

  /**
   * Release per-thread resources such as a client session.
   */
  protected void closeThreadResources() {
    // no-op
  }

  protected void flushBulkInserts() {
    if (bulkInserts.isEmpty() || bulkInsertTable == null) {
      return;
    }
    MongoCollection<Document> bulkCollection = db.getCollection(bulkInsertTable);
    if (useUpsert) {
      List<UpdateOneModel<Document>> updates = new ArrayList<>(bulkInserts.size());
      for (Document doc : bulkInserts) {
        updates.add(new UpdateOneModel<>(
            new Document("_id", doc.get("_id")),
            new Document("$set", doc),
            UPDATE_WITH_UPSERT));
      }
      doBulkWrite(bulkCollection, updates);
    } else {
      doInsertMany(bulkCollection, bulkInserts);
    }
    bulkInserts.clear();
    bulkInsertTable = null;
  }

  protected static FindIterable<Document> applyProjection(FindIterable<Document> find,
                                                          Document projection) {
    return projection != null ? find.projection(projection) : find;
  }

  private byte[] applyCompressibility(byte[] data) {
    long string_length = data.length;

    long random_string_length = Math.round(string_length / compressibility);
    long compressible_len = string_length - random_string_length;
    for (int i = 0; i < compressible_len; i++)
      data[i] = 97;
    return data;
  }

  private Document buildRecord(String key, Map<String, ByteIterator> values) {
    Document r = new Document("_id", key);
    for (String k : values.keySet()) {
      byte[] data = overrideDataIfDiscrete(k, values.get(k).toArray());
      if (datatype.equals("string")) {
        r.put(k, new String(applyCompressibility(data)));
      } else {
        r.put(k, applyCompressibility(data));
      }
    }
    return r;
  }

  private Document buildFieldsToSet(Map<String, ByteIterator> values) {
    Document fieldsToSet = new Document();
    for (String tmpKey : values.keySet()) {
      byte[] data = overrideDataIfDiscrete(tmpKey, values.get(tmpKey).toArray());
      if (datatype.equals("string")) {
        fieldsToSet.put(tmpKey, new String(applyCompressibility(data)));
      } else {
        fieldsToSet.put(tmpKey, applyCompressibility(data));
      }
    }
    return fieldsToSet;
  }

  private static Document buildProjection(Set<String> fields) {
    if (fields == null) {
      return null;
    }
    Document projection = new Document();
    for (final String field : fields) {
      projection.put(field, INCLUDE);
    }
    return projection;
  }

  protected abstract Document doFindOne(Document query, Document projection);

  protected abstract List<Document> doFindMany(Document query, Document projection, Document sort,
                                               int recordcount);

  protected abstract void doInsertOne(MongoCollection<Document> collection, Document document);

  protected abstract void doReplaceOne(MongoCollection<Document> collection, Document filter,
                                       Document document);

  protected abstract void doInsertMany(MongoCollection<Document> collection, List<Document> documents);

  protected abstract void doBulkWrite(MongoCollection<Document> collection,
                                      List<UpdateOneModel<Document>> updates);

  protected abstract long doDeleteMany(MongoCollection<Document> collection, Document filter);

  protected abstract UpdateResult doUpdateOne(MongoCollection<Document> collection, Document filter,
                                              Document update);

  @Override
  public Status delete(String table, String key) {
    try {
      flushBulkInserts();
      MongoCollection<Document> collection = db.getCollection(table);
      Document q = new Document("_id", key);
      long deleted = doDeleteMany(collection, q);
      if (deleted == 0) {
        return Status.NOT_FOUND;
      }
      return Status.OK;
    } catch (Exception e) {
      LOGGER.error("delete error", e);
      return Status.ERROR;
    }
  }

  @Override
  public Status insert(String table, String key,
                       Map<String, ByteIterator> values) {
    try {
      MongoCollection<Document> collection = db.getCollection(table);
      Document r = buildRecord(key, values);

      if (BATCHSIZE == 1) {
        if (useUpsert) {
          doReplaceOne(collection, new Document("_id", key), r);
        } else {
          doInsertOne(collection, r);
        }
        return Status.OK;
      }

      if (bulkInsertTable != null && !bulkInsertTable.equals(table)) {
        flushBulkInserts();
      }
      bulkInsertTable = table;
      bulkInserts.add(r);
      if (bulkInserts.size() < BATCHSIZE) {
        return Status.BATCHED_OK;
      }

      flushBulkInserts();
      return Status.OK;
    } catch (Exception e) {
      LOGGER.error("insert error on key {}", key, e);
      bulkInserts.clear();
      bulkInsertTable = null;
      return Status.ERROR;
    }
  }

  @Override
  public Status read(String table, String key, Set<String> fields,
                     Map<String, ByteIterator> result) {
    try {
      flushBulkInserts();
      Document q = new Document("_id", key);
      Document queryResult = doFindOne(q, buildProjection(fields));
      if (queryResult != null) {
        fillMap(result, queryResult);
        return Status.OK;
      }
      LOGGER.debug("No results returned for key {}", key);
      return Status.NOT_FOUND;
    } catch (Exception e) {
      LOGGER.error("read error", e);
      return Status.ERROR;
    }
  }

  @Override
  public Status update(String table, String key,
                       Map<String, ByteIterator> values) {
    try {
      flushBulkInserts();
      MongoCollection<Document> collection = db.getCollection(table);
      Document q = new Document("_id", key);
      Document u = new Document();
      u.put("$set", buildFieldsToSet(values));
      UpdateResult res = doUpdateOne(collection, q, u);
      if (res.getMatchedCount() == 0) {
        LOGGER.debug("Nothing updated for key {}", key);
        return Status.NOT_FOUND;
      }
      return Status.OK;
    } catch (Exception e) {
      LOGGER.error("update error", e);
      return Status.ERROR;
    }
  }

  @Override
  public Status scan(String table, String startkey, int recordcount,
                     Set<String> fields, Vector<HashMap<String, ByteIterator>> result) {
    try {
      flushBulkInserts();
      Document scanRange = new Document("$gte", startkey);
      Document q = new Document("_id", scanRange);
      Document sort = new Document("_id", INCLUDE);

      List<Document> docs = doFindMany(q, buildProjection(fields), sort, recordcount);
      if (docs.isEmpty()) {
        LOGGER.debug("Nothing found in scan for key {}", startkey);
        return Status.NOT_FOUND;
      }

      result.ensureCapacity(recordcount);
      for (Document obj : docs) {
        HashMap<String, ByteIterator> resultMap = new HashMap<>();
        fillMap(resultMap, obj);
        result.add(resultMap);
      }

      return Status.OK;
    } catch (Exception e) {
      LOGGER.error("scan error", e);
      return Status.ERROR;
    }
  }

  /**
   * Convert document field values into the ByteIterator map expected by YCSB.
   *
   * @param resultMap result map
   * @param document  source document
   */
  protected void fillMap(Map<String, ByteIterator> resultMap, Document document) {
    for (Map.Entry<String, Object> entry : document.entrySet()) {
      String field = entry.getKey();
      Object value = entry.getValue();
      if ("_id".equals(field) || value == null) {
        continue;
      }
      if (value instanceof Binary) {
        resultMap.put(field, new ByteArrayByteIterator(((Binary) value).getData()));
      } else if (value instanceof byte[]) {
        resultMap.put(field, new ByteArrayByteIterator((byte[]) value));
      } else if (value instanceof String) {
        resultMap.put(field, new StringByteIterator((String) value));
      } else {
        resultMap.put(field, new StringByteIterator(value.toString()));
      }
    }
  }
}
