package com.xgen.mongot.standalone.server;

import com.google.errorprone.annotations.Var;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.xgen.mongot.cursor.MongotCursorResultInfo;
import com.xgen.mongot.standalone.catalog.StandaloneDefinitionValidator;
import com.xgen.mongot.standalone.grpc.QueryResponse;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.mongot.util.bson.BsonArrayBuilder;
import io.grpc.Status;
import java.util.ArrayDeque;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;

/** Pages one byte-bounded engine batch into complete gRPC responses. */
final class StandaloneQueryBatch {
  private static final int EMPTY_RESULTS_BYTES =
      encode(new BsonDocument("results", new BsonArray())).size();

  private final ArrayDeque<BsonValue> hits;
  private final boolean engineExhausted;
  private final ByteString explain;

  StandaloneQueryBatch(MongotCursorResultInfo batch, boolean plannerOnly) {
    this.hits = plannerOnly ? new ArrayDeque<>() : new ArrayDeque<>(batch.batch.asArray());
    this.engineExhausted = plannerOnly || batch.exhausted;
    this.explain = batch.explainResult.map(e -> encode(e.toBson())).orElse(ByteString.EMPTY);
  }

  boolean hasBufferedHits() {
    return !this.hits.isEmpty();
  }

  boolean engineExhausted() {
    return this.engineExhausted;
  }

  QueryResponse take(long cursorId, String generation, ByteString metadata, int count, int limit) {
    var header =
        QueryResponse.newBuilder().setGenerationId(generation).setExplainBson(this.explain);
    int terminalHeader = header.build().getSerializedSize();
    long continuationHeader =
        (long) terminalHeader
            + CodedOutputStream.computeUInt64Size(QueryResponse.CURSOR_ID_FIELD_NUMBER, cursorId);
    int metaBytes =
        metadata.isEmpty()
            ? 0
            : CodedOutputStream.computeBytesSize(
                QueryResponse.METADATA_BSON_FIELD_NUMBER, metadata);
    var results = new BsonArray();
    @Var int bsonSize = EMPTY_RESULTS_BYTES;
    while (hasBufferedHits() && results.size() < count) {
      var doc = this.hits.getFirst().asDocument();
      var raw = doc instanceof RawBsonDocument r ? r : BsonUtils.documentToRaw(doc);
      long candidate =
          bsonSize + BsonArrayBuilder.encodedElementSize(results.size(), raw).toBytes();
      long fixed =
          this.hits.size() == 1 && this.engineExhausted ? terminalHeader : continuationHeader;
      if (!fits(candidate, fixed + metaBytes, limit)) {
        // First-page metadata can fill a response on its own. Retain the hit only if a GetMore
        // can actually deliver it, so a cursor can never repeat an empty page indefinitely.
        if (results.isEmpty() && (metadata.isEmpty() || !fits(candidate, fixed, limit))) {
          throw tooLarge();
        }
        break;
      }
      results.add(raw);
      this.hits.removeFirst();
      bsonSize = (int) candidate;
    }

    if (hasBufferedHits() || !this.engineExhausted) {
      header.setCursorId(cursorId);
    }
    var response =
        header
            .setMetadataBson(metadata)
            .setBatchBson(encode(new BsonDocument("results", results)))
            .build();
    if (response.getSerializedSize() > limit) {
      throw tooLarge();
    }
    return response;
  }

  private static boolean fits(long bsonSize, long headerSize, int limit) {
    return bsonSize <= limit
        && headerSize
                + CodedOutputStream.computeTagSize(QueryResponse.BATCH_BSON_FIELD_NUMBER)
                + CodedOutputStream.computeUInt32SizeNoTag((int) bsonSize)
                + bsonSize
            <= limit;
  }

  static ByteString encode(BsonDocument document) {
    return ByteString.copyFrom(StandaloneDefinitionValidator.encode(document));
  }

  private static RuntimeException tooLarge() {
    return Status.RESOURCE_EXHAUSTED
        .withDescription("Query response exceeds the configured byte limit")
        .asRuntimeException();
  }
}
