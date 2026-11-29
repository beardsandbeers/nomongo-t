package com.xgen.mongot.standalone.server;

import static com.google.common.truth.Truth.assertThat;

import com.google.protobuf.ByteString;
import com.xgen.mongot.cursor.MongotCursorResultInfo;
import java.util.stream.IntStream;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.RawBsonDocument;
import org.junit.Test;

public class StandaloneQueryBatchTest {
  @Test
  public void take_exactTerminalLimit_includesAllHitsWithoutChargingForACursor() {
    var hits =
        new BsonArray(
            IntStream.range(0, 12)
                .mapToObj(i -> new BsonDocument("_id", new BsonInt32(i)))
                .toList());
    var engine = new MongotCursorResultInfo(true, hits, "test");
    int exactSize =
        new StandaloneQueryBatch(engine, false)
            .take(1234, "generation", ByteString.EMPTY, 100, 1000)
            .getSerializedSize();

    var response =
        new StandaloneQueryBatch(engine, false)
            .take(1234, "generation", ByteString.EMPTY, 100, exactSize);

    assertThat(response.getSerializedSize()).isEqualTo(exactSize);
    assertThat(response.getCursorId()).isEqualTo(0);
    assertThat(new RawBsonDocument(response.getBatchBson().toByteArray()).getArray("results"))
        .isEqualTo(hits);
  }

  @Test
  public void take_metadataFillsFirstPage_deliversBufferedHitsOnSmallerGetMore() {
    var hit = BsonDocument.parse("{_id:1, title:'coffee beans'}");
    var batch =
        new StandaloneQueryBatch(
            new MongotCursorResultInfo(true, new BsonArray(java.util.List.of(hit, hit)), "test"),
            false);

    var first = batch.take(1234, "generation", ByteString.copyFrom(new byte[74]), 100, 128);
    var second = batch.take(1234, "generation", ByteString.EMPTY, 1, 128);
    var last = batch.take(1234, "generation", ByteString.EMPTY, 1, 128);

    assertThat(first.getCursorId()).isEqualTo(1234);
    assertThat(new RawBsonDocument(first.getBatchBson().toByteArray()).getArray("results"))
        .isEmpty();
    assertThat(second.getCursorId()).isEqualTo(1234);
    assertThat(new RawBsonDocument(second.getBatchBson().toByteArray()).getArray("results"))
        .containsExactly(hit);
    assertThat(last.getCursorId()).isEqualTo(0);
    assertThat(new RawBsonDocument(last.getBatchBson().toByteArray()).getArray("results"))
        .containsExactly(hit);
  }
}
