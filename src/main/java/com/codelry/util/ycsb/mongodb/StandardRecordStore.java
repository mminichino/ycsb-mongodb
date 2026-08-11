package com.codelry.util.ycsb.mongodb;

import com.mongodb.ReadPreference;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.result.UpdateResult;
import com.codelry.util.ycsb.workloads.CoreWorkload;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * Cross-platform record store using explicit primary pinning and optional primary
 * fallback. Compatible with MongoDB-compatible services such as Amazon DocumentDB
 * that do not support native causally consistent sessions.
 */
class StandardRecordStore extends MongoRecordStore {

  /**
   * When true (workloads with concurrent inserts and reads/scans), pin reads/scans
   * to the primary for read-your-writes correctness.
   */
  private final boolean readAndInsert;

  /**
   * When true, point reads try the configured read preference first and fall back
   * to primary on miss (best-effort under secondaryPreferred).
   */
  private final boolean fallbackPrimary;

  StandardRecordStore(Properties props, MongoConfig mongoConfig) {
    super(props, mongoConfig);
    this.readAndInsert = Boolean.parseBoolean(
        props.getProperty(CoreWorkload.READ_AND_INSERT_PROPERTY,
            CoreWorkload.READ_AND_INSERT_PROPERTY_DEFAULT));
    this.fallbackPrimary = mongoConfig.isReadFallbackPrimary();
  }

  /**
   * Find a document. When {@code readandinsert} is true, reads from primary only.
   * Otherwise, if {@code mongodb.read.fallbackPrimary} is true, tries the configured
   * read preference first and retries on primary on miss. One round trip on hit;
   * the second trip only when falling back.
   */
  @Override
  protected Document doFindOne(Document q, Document projection) {
    if (fallbackPrimary && !readAndInsert) {
      Document doc = applyProjection(collection.find(q), projection).first();
      if (doc != null) {
        return doc;
      }
      LOGGER.debug("Document not visible under default read preference; retrying on primary");
      return applyProjection(
          collection.withReadPreference(ReadPreference.primary()).find(q), projection)
          .first();
    }

    MongoCollection<Document> readCollection = readAndInsert
        ? collection.withReadPreference(ReadPreference.primary())
        : collection;
    return applyProjection(readCollection.find(q), projection).first();
  }

  /**
   * Range scan. When {@code readandinsert} is true, scans from primary only;
   * otherwise uses the configured read preference. No primary fallback retry.
   */
  @Override
  protected List<Document> doFindMany(Document q, Document projection, Document sort,
                                      int recordcount) {
    MongoCollection<Document> readCollection = readAndInsert
        ? collection.withReadPreference(ReadPreference.primary())
        : collection;
    return applyProjection(readCollection.find(q), projection)
        .sort(sort)
        .limit(recordcount)
        .batchSize(recordcount)
        .into(new ArrayList<>(recordcount));
  }

  @Override
  protected void doInsertOne(MongoCollection<Document> collection, Document document) {
    collection.insertOne(document);
  }

  @Override
  protected void doReplaceOne(MongoCollection<Document> collection, Document filter,
                              Document document) {
    collection.replaceOne(filter, document, REPLACE_WITH_UPSERT);
  }

  @Override
  protected void doInsertMany(MongoCollection<Document> collection, List<Document> documents) {
    collection.insertMany(documents, INSERT_UNORDERED);
  }

  @Override
  protected void doBulkWrite(MongoCollection<Document> collection,
                             List<UpdateOneModel<Document>> updates) {
    collection.bulkWrite(updates);
  }

  @Override
  protected long doDeleteMany(MongoCollection<Document> collection, Document filter) {
    return collection.deleteMany(filter).getDeletedCount();
  }

  @Override
  protected UpdateResult doUpdateOne(MongoCollection<Document> collection, Document filter,
                                     Document update) {
    return collection.updateOne(filter, update);
  }
}
