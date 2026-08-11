package com.codelry.util.ycsb.mongodb;

import com.mongodb.ClientSessionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.result.UpdateResult;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * MongoDB-native record store. Each YCSB worker thread uses a {@link ClientSession}
 * with causal consistency, so read-your-writes is handled by the server instead of
 * primary pinning or primary-fallback retries.
 */
class NativeRecordStore extends MongoRecordStore {

  private final ClientSession session;

  NativeRecordStore(Properties props, MongoConfig mongoConfig) {
    super(props, mongoConfig);
    try {
      this.session = mongo.startSession(
          ClientSessionOptions.builder().causallyConsistent(true).build());
    } catch (RuntimeException e) {
      disconnect();
      throw e;
    }
  }

  @Override
  protected void closeThreadResources() {
    if (session != null) {
      try {
        session.close();
      } catch (Exception e) { /* ignore */ }
    }
  }

  @Override
  protected Document doFindOne(Document q, Document projection) {
    return applyProjection(collection.find(session, q), projection).first();
  }

  @Override
  protected List<Document> doFindMany(Document q, Document projection, Document sort,
                                      int recordcount) {
    return applyProjection(collection.find(session, q), projection)
        .sort(sort)
        .limit(recordcount)
        .batchSize(recordcount)
        .into(new ArrayList<>(recordcount));
  }

  @Override
  protected void doInsertOne(MongoCollection<Document> collection, Document document) {
    collection.insertOne(session, document);
  }

  @Override
  protected void doReplaceOne(MongoCollection<Document> collection, Document filter,
                              Document document) {
    collection.replaceOne(session, filter, document, REPLACE_WITH_UPSERT);
  }

  @Override
  protected void doInsertMany(MongoCollection<Document> collection, List<Document> documents) {
    collection.insertMany(session, documents, INSERT_UNORDERED);
  }

  @Override
  protected void doBulkWrite(MongoCollection<Document> collection,
                             List<UpdateOneModel<Document>> updates) {
    collection.bulkWrite(session, updates);
  }

  @Override
  protected long doDeleteMany(MongoCollection<Document> collection, Document filter) {
    return collection.deleteMany(session, filter).getDeletedCount();
  }

  @Override
  protected UpdateResult doUpdateOne(MongoCollection<Document> collection, Document filter,
                                     Document update) {
    return collection.updateOne(session, filter, update);
  }
}
