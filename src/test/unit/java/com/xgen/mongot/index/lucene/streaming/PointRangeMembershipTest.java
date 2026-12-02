package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;

import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.index.query.VectorStreamResourceLimitException;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.LongStream;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.PointInSetQuery;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.junit.Test;
import org.mockito.MockMakers;

public class PointRangeMembershipTest {
  @Test
  public void compile_pointSetAcrossReservationBatches_preservesExactQuota() throws IOException {
    var low = new Document();
    low.add(new LongPoint("price", 10));
    var match = new Document();
    match.add(new LongPoint("price", 524));
    var high = new Document();
    high.add(new LongPoint("price", 1000));
    long expectedCharge = 64L + 514 * 48L;
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocuments(List.of(low, match, high));
      try (var reader = DirectoryReader.open(writer);
          var competing = new DeepStreamMemory()) {
        competing.reserve(DeepStreamMemory.LIMIT - expectedCharge - 1);
        var leaf = reader.leaves().getFirst().reader();
        var keys =
            LongStream.concat(LongStream.rangeClosed(11, 524), LongStream.of(1001)).toArray();
        var query = (PointInSetQuery) LongPoint.newSetQuery("price", keys);
        try (var blocker = new DeepStreamMemory();
            var rejected = new DeepStreamMemory()) {
          blocker.reserve(2);
          assertThrows(
              VectorStreamResourceLimitException.class,
              () -> PointMembership.compile(leaf, query, null, rejected, false));
        }

        try (var memory =
            mock(
                DeepStreamMemory.class,
                withSettings().defaultAnswer(CALLS_REAL_METHODS).mockMaker(MockMakers.INLINE))) {
          var matches = new boolean[3];
          PointMembership.compile(leaf, query, null, memory, false)
              .test(new int[] {0, 1, 2}, matches);

          assertThat(matches).isEqualTo(new boolean[] {false, true, false});
          assertThat(memory.bytes()).isEqualTo(expectedCharge);
          verify(memory, atMost(5)).reserve(anyLong());
        }
      }
    }
  }

  @Test
  public void compile_pointSetWithOutOfRangeValues_chargesOnlySegmentValues() throws IOException {
    var low = new Document();
    low.add(new LongPoint("price", 10));
    var middle = new Document();
    middle.add(new LongPoint("price", 20));
    var high = new Document();
    high.add(new LongPoint("price", 30));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocuments(List.of(low, middle, high, new Document()));
      try (var reader = DirectoryReader.open(writer);
          var competing = new DeepStreamMemory()) {
        competing.reserve(DeepStreamMemory.LIMIT - 512);
        var leaf = reader.leaves().getFirst().reader();
        var compact = (PointInSetQuery) LongPoint.newSetQuery("price", 20, 30);
        var paddedValues =
            LongStream.concat(
                    LongStream.concat(LongStream.range(-10_000, 0), LongStream.of(20, 30)),
                    LongStream.range(100, 10_100))
                .toArray();
        var padded = (PointInSetQuery) LongPoint.newSetQuery("price", paddedValues);
        var docs = new int[] {0, 1, 2, 3};
        var compactMatches = new boolean[docs.length];
        long compactBytes;
        try (var memory = new DeepStreamMemory()) {
          PointMembership.compile(leaf, compact, null, memory, false).test(docs, compactMatches);
          assertThat(compactMatches).isEqualTo(new boolean[] {false, true, true, false});
          compactBytes = memory.bytes();
        }

        try (var memory = new DeepStreamMemory()) {
          var matches = new boolean[docs.length];
          PointMembership.compile(leaf, padded, null, memory, false).test(docs, matches);

          assertThat(matches).isEqualTo(compactMatches);
          assertThat(memory.bytes()).isEqualTo(compactBytes);
        }
      }
    }
  }

  @Test
  public void compile_pointSetsOutsideOrCoveringUniformLeaf_leaveNoReservation()
      throws IOException {
    var doc = new Document();
    doc.add(new LongPoint("price", 10));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(doc);
      try (var reader = DirectoryReader.open(writer);
          var memory = new DeepStreamMemory()) {
        var leaf = reader.leaves().getFirst().reader();
        var outsideValues = LongStream.range(11, 10_011).toArray();
        var insideValues = LongStream.range(10, 10_010).toArray();
        var outside = (PointInSetQuery) LongPoint.newSetQuery("price", outsideValues);
        var includes = (PointInSetQuery) LongPoint.newSetQuery("price", insideValues);

        assertThat(PointMembership.compile(leaf, outside, null, memory, false))
            .isSameInstanceAs(CandidateFilter.NONE);
        assertThat(PointMembership.compile(leaf, includes, null, memory, false))
            .isSameInstanceAs(CandidateFilter.ALL);
        assertThat(memory.bytes()).isEqualTo(0);
      }
    }
  }

  @Test
  public void test_deadlineAfterAcceptingWholePointTree_interruptsPostingVisits()
      throws IOException {
    var priced = new Document();
    priced.add(new LongPoint("price", 10));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      int missingPrice = 16_384;
      writer.addDocuments(Collections.nCopies(missingPrice, priced));
      writer.addDocument(new Document());
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer)) {
        var expired = new AtomicBoolean();
        var leaf = reader.leaves().getFirst().reader();
        var range = (PointRangeQuery) LongPoint.newRangeQuery("price", 5, 15);
        var docs = new int[] {missingPrice - 1, missingPrice};
        var matches = new boolean[docs.length];
        PointMembership.compile(leaf, range, null).test(docs, matches);
        assertThat(matches).isEqualTo(new boolean[] {true, false});
        var membership = PointMembership.compile(leaf, range, () -> expired.getAndSet(true));
        var interrupted = new boolean[docs.length];

        assertThrows(DeadlineExceededException.class, () -> membership.test(docs, interrupted));
        assertThat(interrupted[0]).isFalse();

        var countingExpired = new AtomicBoolean();
        try (var memory = new DeepStreamMemory()) {
          var counting = PointMembership.compile(leaf, range, countingExpired::get, memory);
          counting.test(docs, matches, 1);
          assertThat(matches).isEqualTo(new boolean[] {true, false});
          assertThat(memory.bytes()).isEqualTo(0L);
          countingExpired.set(true);
          assertThrows(DeadlineExceededException.class, () -> counting.test(docs, interrupted));
          assertThat(memory.bytes()).isGreaterThan(0L);
        }
      }
    }
  }

  @Test
  public void test_collidingDocumentIds_checksExactBatchMembership() throws IOException {
    var outside = new Document();
    outside.add(new LongPoint("price", 5));
    var inside = new Document();
    inside.add(new LongPoint("price", 10));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocuments(Collections.nCopies(2, outside));
      writer.addDocuments(Collections.nCopies(8190, new Document()));
      writer.addDocuments(Collections.nCopies(2, inside));
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer)) {
        var query = (PointRangeQuery) LongPoint.newRangeQuery("price", 10, 20);
        var membership = PointMembership.compile(reader.leaves().getFirst().reader(), query, null);
        var matches = new boolean[3];

        membership.test(new int[] {0, 1, 8192}, matches);

        assertThat(matches).asList().containsExactly(false, false, true).inOrder();
      }
    }
  }
}
