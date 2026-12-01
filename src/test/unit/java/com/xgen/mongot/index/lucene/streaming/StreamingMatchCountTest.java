package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.Assert.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import com.xgen.mongot.index.query.DeadlineExceededException;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.KnnVectorValues.DocIndexIterator;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.junit.Test;

public class StreamingMatchCountTest {
  @Test
  public void count_absentRequiredTerm_canFinishWithNoBitmapCapacity() throws IOException {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      var doc = new Document();
      doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
      doc.add(new StringField("tag", "0", Field.Store.NO));
      writer.addDocument(doc);
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var members =
            new TermInSetQuery(
                "tag",
                IntStream.range(0, 17).mapToObj(i -> new BytesRef(Integer.toString(i))).toList());
        var absent = new TermQuery(new Term("tag", "absent"));
        for (boolean absentFirst : new boolean[] {true, false}) {
          var filter =
              new BooleanQuery.Builder()
                  .add(absentFirst ? absent : members, BooleanClause.Occur.FILTER)
                  .add(absentFirst ? members : absent, BooleanClause.Occur.FILTER)
                  .build();
          assertThat(searcher.count(filter)).isEqualTo(0);
          assertThat(count(searcher, filter, Long.MAX_VALUE).value()).isEqualTo(0);
          try (var competing = new DeepStreamMemory()) {
            competing.reserve(DeepStreamMemory.LIMIT - 2 * 512);
            assertThat(count(searcher, filter, Long.MAX_VALUE))
                .isEqualTo(new TotalHits(0, TotalHits.Relation.EQUAL_TO));
          }
        }
      }
    }
  }

  @Test
  public void count_twoRareTermsInDenseVectorField_boundsVectorReads() throws IOException {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int i = 0; i < 8192; i++) {
        var doc = new Document();
        doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
        if (i == 1024 || i == 4096) {
          doc.add(new StringField("tag", "blue", Field.Store.NO));
        }
        if (i == 4096 || i == 8191) {
          doc.add(new StringField("tag", "red", Field.Store.NO));
        }
        writer.addDocument(doc);
      }
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = reader.leaves().getFirst().reader();
        var reads = new AtomicInteger();
        leaf.incRef();
        try (var observed = countingVectorReads(leaf, reads)) {
          var searcher = new IndexSearcher(observed);
          var filter =
              new TermInSetQuery("tag", List.of(new BytesRef("blue"), new BytesRef("red")));
          assertThat(searcher.count(filter)).isEqualTo(3);
          assertThat(count(searcher, filter, Long.MAX_VALUE))
              .isEqualTo(new TotalHits(3, TotalHits.Relation.EQUAL_TO));
          assertWithMessage("vector iterator steps for four postings across three documents")
              .that(reads.get())
              .isAtMost(256);
        }
      }
    }
  }

  @Test
  public void count_sparseVectorsWithOverlappingTermPostings_excludesDeletedAndMissingVectors()
      throws IOException {
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      for (int i = 0; i < 128; i++) {
        var doc = new Document();
        doc.add(new StringField("id", Integer.toString(i), Field.Store.NO));
        doc.add(new LongPoint("price", i));
        if (i % 2 == 0) {
          doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
        }
        if (i < 5) {
          doc.add(new StringField("tag", "blue", Field.Store.NO));
        }
        if (i >= 4 && i < 9) {
          doc.add(new StringField("tag", "red", Field.Store.NO));
        }
        writer.addDocument(doc);
      }
      writer.commit();
      writer.deleteDocuments(new Term("id", "2"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var tags = new TermInSetQuery("tag", List.of(new BytesRef("blue"), new BytesRef("red")));
        var filtered =
            new BooleanQuery.Builder()
                .add(tags, BooleanClause.Occur.FILTER)
                .add(LongPoint.newRangeQuery("price", 3, 7), BooleanClause.Occur.FILTER)
                .build();

        assertThat(count(searcher, tags, Long.MAX_VALUE))
            .isEqualTo(new TotalHits(4, TotalHits.Relation.EQUAL_TO)); // 0, 4, 6, 8
        assertThat(count(searcher, filtered, Long.MAX_VALUE))
            .isEqualTo(new TotalHits(2, TotalHits.Relation.EQUAL_TO)); // 4, 6
      }
    }
  }

  @Test
  public void count_selectiveTermCrossingOneBatch_boundsVectorReads() throws IOException {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int i = 0; i < 8192; i++) {
        var doc = new Document();
        doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
        if (i < 256) {
          doc.add(new StringField("tag", "control", Field.Store.NO));
        }
        if (i < 257) {
          doc.add(new StringField("tag", "oneMore", Field.Store.NO));
        }
        writer.addDocument(doc);
      }
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = reader.leaves().getFirst().reader();
        var reads = new AtomicInteger();
        leaf.incRef();
        try (var observed = countingVectorReads(leaf, reads)) {
          var searcher = new IndexSearcher(observed);
          for (String tag : new String[] {"control", "oneMore"}) {
            var term = new Term("tag", tag);
            int expected = reader.docFreq(term);
            for (long stopAfter : new long[] {1001, Long.MAX_VALUE}) {
              reads.set(0);
              assertThat(count(searcher, new TermQuery(term), stopAfter))
                  .isEqualTo(new TotalHits(expected, TotalHits.Relation.EQUAL_TO));
              assertWithMessage("vector iterator steps for %s matching postings", expected)
                  .that(reads.get())
                  .isEqualTo(0);
            }
          }
        }
      }
    }
  }

  @Test
  public void count_sparseVectorsAndDeletes_usesRarestRequiredTermInEitherOrder()
      throws IOException {
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      for (int i = 0; i < 4096; i++) {
        var doc = new Document();
        if (i % 8 != 0) {
          doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
        } else {
          doc.add(new StringField("tag", "noVector", Field.Store.NO));
        }
        if (i < 3000) {
          doc.add(new StringField("tag", "common", Field.Store.NO));
        }
        if (i < 514) {
          doc.add(new StringField("tag", "rare", Field.Store.NO));
        }
        if (i == 2) {
          doc.add(new StringField("drop", "yes", Field.Store.NO));
        }
        writer.addDocument(doc);
      }
      writer.commit();
      writer.deleteDocuments(new Term("drop", "yes"));
      try (var reader = DirectoryReader.open(writer)) {
        assertThat(reader.leaves()).hasSize(1);
        var leaf = reader.leaves().getFirst().reader();
        var reads = new AtomicInteger();
        leaf.incRef();
        try (var observed = countingVectorReads(leaf, reads)) {
          var rare = new TermQuery(new Term("tag", "rare"));
          var common = new TermQuery(new Term("tag", "common"));
          var searcher = new IndexSearcher(observed);
          long expected = IntStream.range(0, 514).filter(i -> i % 8 != 0 && i != 2).count();
          for (Query query :
              java.util.List.of(
                  rare,
                  new BooleanQuery.Builder()
                      .add(common, BooleanClause.Occur.FILTER)
                      .add(rare, BooleanClause.Occur.MUST)
                      .build(),
                  new BooleanQuery.Builder()
                      .add(rare, BooleanClause.Occur.MUST)
                      .add(common, BooleanClause.Occur.FILTER)
                      .build())) {
            reads.set(0);
            assertThat(count(searcher, query, Long.MAX_VALUE))
                .isEqualTo(new TotalHits(expected, TotalHits.Relation.EQUAL_TO));
            assertThat(reads.get()).isAtMost(514 * 2 + 1);
          }
          reads.set(0);
          searcher.setTimeout(() -> reads.get() >= 128);
          assertThrows(
              DeadlineExceededException.class,
              () -> count(searcher, new TermQuery(new Term("tag", "noVector")), Long.MAX_VALUE));
          assertThat(reads.get()).isAtMost(256);
        }
      }
    }
  }

  private static LeafReader countingVectorReads(LeafReader leaf, AtomicInteger reads) {
    return new FilterLeafReader(leaf) {
      @Override
      public ByteVectorValues getByteVectorValues(String field) throws IOException {
        var values = super.getByteVectorValues(field);
        if (values == null) {
          return null;
        }
        var wrapped = mock(ByteVectorValues.class, delegatesTo(values));
        doAnswer(
                call -> {
                  var iterator = values.iterator();
                  return new DocIndexIterator() {
                    @Override
                    public int index() {
                      return iterator.index();
                    }

                    @Override
                    public int docID() {
                      return iterator.docID();
                    }

                    @Override
                    public long cost() {
                      return iterator.cost();
                    }

                    @Override
                    public int advance(int target) throws IOException {
                      reads.incrementAndGet();
                      return iterator.advance(target);
                    }

                    @Override
                    public int nextDoc() throws IOException {
                      reads.incrementAndGet();
                      return iterator.nextDoc();
                    }
                  };
                })
            .when(wrapped)
            .iterator();
        return wrapped;
      }

      @Override
      public CacheHelper getCoreCacheHelper() {
        return null;
      }

      @Override
      public CacheHelper getReaderCacheHelper() {
        return null;
      }
    };
  }

  @Test
  public void count_sparseVectorsWithMultiplePointsAndDeletes_matchesDocumentOracle()
      throws IOException {
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      int size = 1600;
      for (int i = 0; i < size; i++) {
        var doc = new Document();
        doc.add(new StringField("id", Integer.toString(i), Field.Store.NO));
        if (i % 3 != 0) {
          doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
        }
        // Some documents match on two values and some on only the second.
        doc.add(new LongPoint("price", i % 9));
        doc.add(new LongPoint("price", i % 5));
        if (i % 4 != 0) {
          doc.add(new StringField("tag", "blue", Field.Store.NO));
        }
        writer.addDocument(doc);
        if (i == 799) {
          writer.commit();
        }
      }
      writer.deleteDocuments(new Term("id", "7"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var range = LongPoint.newRangeQuery("price", 1, 3);
        var tag =
            new BooleanQuery.Builder()
                .add(new TermQuery(new Term("tag", "blue")), BooleanClause.Occur.FILTER)
                .build();
        var query =
            new BooleanQuery.Builder()
                .add(range, BooleanClause.Occur.FILTER)
                .add(tag, BooleanClause.Occur.FILTER)
                .build();
        long expected =
            IntStream.range(0, size)
                .filter(
                    i ->
                        i != 7
                            && i % 3 != 0
                            && i % 4 != 0
                            && ((i % 9 >= 1 && i % 9 <= 3) || (i % 5 >= 1 && i % 5 <= 3)))
                .count();
        assertThat(count(searcher, query, Long.MAX_VALUE))
            .isEqualTo(new TotalHits(expected, TotalHits.Relation.EQUAL_TO));
        var limited = count(searcher, query, 10);
        assertThat(limited.relation()).isEqualTo(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);
        assertThat(limited.value()).isAtLeast(10L);
        assertThat(limited.value()).isLessThan(expected);
        assertThat(count(searcher, null, Long.MAX_VALUE).value())
            .isEqualTo(IntStream.range(0, size).filter(i -> i % 3 != 0 && i != 7).count());
        assertThat(
                StreamingMatchCount.count(
                        searcher, "v", VectorEncoding.FLOAT32, null, Long.MAX_VALUE)
                    .value())
            .isEqualTo(0);

        // The range comes before the nested tag filter. Leave just enough for the mandatory
        // clauses. An optional point bitmap must not consume the tag filter's reservation.
        try (var competing = new DeepStreamMemory()) {
          competing.reserve(DeepStreamMemory.LIMIT - 3 * 512);
          assertThat(count(searcher, query, Long.MAX_VALUE).value()).isEqualTo(expected);
        }

        // A deadline must fail the count and release its filter reservations.
        var checks = new AtomicInteger();
        searcher.setTimeout(() -> checks.incrementAndGet() >= 12);
        assertThrows(DeadlineExceededException.class, () -> count(searcher, query, Long.MAX_VALUE));
        try (var capacity = new DeepStreamMemory()) {
          capacity.reserve(DeepStreamMemory.LIMIT);
        }
      }
    }
  }

  private static TotalHits count(IndexSearcher searcher, Query query, long stopAfter)
      throws IOException {
    return StreamingMatchCount.count(searcher, "v", VectorEncoding.BYTE, query, stopAfter);
  }
}
