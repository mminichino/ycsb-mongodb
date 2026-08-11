package com.codelry.util.ycsb.mongodb;

import com.codelry.util.ycsb.ByteIterator;
import com.codelry.util.ycsb.DB;
import com.codelry.util.ycsb.DBException;
import com.codelry.util.ycsb.Status;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MongoDB client for YCSB framework.
 * -
 * Properties to set:
 * -
 * mongodb.host=localhost mongodb.port=27017 mongodb.database=ycsb mongodb.writeConcern=acknowledged
 * mongodb.mode=native (default; causally consistent sessions) or mongodb.mode=standard
 * (DocumentDB-compatible primary pinning / fallback)
 * For a replica set use mongodb.replicaSet=nameOfYourReplSet
 * For multiple hosts, use a comma-separated list.
 *
 * @author ypai
 */
public class MongoDbClientBinding extends DB {

  /**
   * Logger
   */
  private static final Logger LOGGER = LoggerFactory.getLogger(MongoDbClientBinding.class);

  private RecordStore recordStore;

  /**
   * Initialize any state for this DB.
   * Called once per DB instance; there is one DB instance per client thread.
   */
  @Override
  public void init() throws DBException {
    Properties props = new Properties();
    props.putAll(getProperties());
    MongoConfig mongoConfig = new MongoConfig(props);
    props.putAll(mongoConfig.asProperties());

    try {
      if (mongoConfig.isNativeMode()) {
        recordStore = new NativeRecordStore(props, mongoConfig);
      } else {
        recordStore = new StandardRecordStore(props, mongoConfig);
      }
    } catch (Exception e) {
      LOGGER.error("Could not initialize MongoDB connection pool for Loader", e);
      throw new DBException(e);
    }
  }

  /**
   * Clean up any state for this DB.
   * Called once per DB instance; there is one DB instance per client thread.
   */
  @Override
  public void cleanup() {
    if (recordStore != null) {
      recordStore.disconnect();
    }
  }

  @Override
  public Status delete(String table, String key) {
    return recordStore.delete(table, key);
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values) {
    return recordStore.insert(table, key, values);
  }

  @Override
  public Status read(String table, String key, Set<String> fields,
                     Map<String, ByteIterator> result) {
    return recordStore.read(table, key, fields, result);
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values) {
    return recordStore.update(table, key, values);
  }

  @Override
  public Status scan(String table, String startkey, int recordcount,
                     Set<String> fields, Vector<HashMap<String, ByteIterator>> result) {
    return recordStore.scan(table, startkey, recordcount, fields, result);
  }
}
