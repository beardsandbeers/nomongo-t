package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.Assert.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;

import com.xgen.mongot.index.query.DeadlineExceededException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.KnnVectorValues.DocIndexIterator;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.junit.Test;

public class StreamingMatchCountTest {
  @Test
  public void count_longPostingList_skipsGapsWithoutReadingEveryPredecessor() throws IOException {
    int groups = 512;
    var vector = vectorDocument();
    var documents =
        Collections.nCopies(groups, List.of(vector, vector, taggedDocument("common"))).stream()
            .flatMap(List::stream)
            .toList();
    assertOrdinalBudget(
        "long posting list", documents, List.of("absent", "common"), 0, 3 * groups + 8);
  }

  @Test
  public void count_adjacentTerms_reuseTheSameVectorGap() throws IOException {
    var tags = orderedTags(256);
    var vector = vectorDocument();
    for (boolean samePosting : List.of(true, false)) {
      var documents = new ArrayList<Document>();
      documents.add(vector);
      for (int i = 0; i <= tags.size(); i++) {
        var first = new Document();
        var last = samePosting ? first : new Document();
        if (i < tags.size()) {
          first.add(new StringField("tag", tags.get(i), Field.Store.NO));
        }
        if (i > 0) {
          last.add(new StringField("tag", tags.get(i - 1), Field.Store.NO));
        }
        documents.add(first);
        if (!samePosting) {
          documents.add(last);
        }
        documents.add(vector);
      }
      assertOrdinalBudget(
          "adjacent terms, same posting = " + samePosting, documents, tags, 0, 2 * tags.size() + 8);
    }
  }

  @Test
  public void count_descendingPostingStarts_boundTheBackwardSeek() throws IOException {
    var tags = orderedTags(256);
    var vector = vectorDocument();
    var documents = new ArrayList<Document>();
    documents.add(vector);
    for (String tag : tags.reversed()) {
      documents.add(taggedDocument(tag));
      documents.add(vector);
    }
    int levels = Integer.SIZE - Integer.numberOfLeadingZeros(tags.size());
    assertOrdinalBudget("descending starts", documents, tags, 0, 2 * tags.size() + 2 * levels + 8);
  }

  @Test
  public void count_postingsStartBeforeFirstVector_rewindsWithoutRereadingOrdinalZero()
      throws IOException {
    var tags = orderedTags(8192);
    var tagged = taggedDocument(tags);

    assertOrdinalBudget(
        "rewind before first vector", List.of(tagged, vectorDocument(), tagged), tags, 0, 1);
  }

  @Test
  public void count_postingsStartAtFirstVector_rewindsAndCountsItOnce() throws IOException {
    var tags = orderedTags(8192);
    // The first term exhausts the vectors before any term can match ordinal zero.
    var firstVector = taggedDocument(tags.subList(1, tags.size()));
    firstVector.add(new KnnByteVectorField("v", new byte[] {1, 0}));
    // The untagged vector keeps the count from terminating after its first distinct match.
    var documents = List.of(new Document(), firstVector, vectorDocument(), taggedDocument(tags));

    // One initial read and one forward probe per term. The rewind can reuse the first vector.
    assertOrdinalBudget("rewind to first vector", documents, tags, 1, 1 + tags.size());
  }

  @Test
  public void count_earlyAndLatePostings_keepShortPrefixSeeksCheap() throws IOException {
    var tags = orderedTags(256);
    var vector = vectorDocument();
    var groups = IntStream.range(0, 8).mapToObj(i -> new Document()).toList();
    for (int i = 0; i < tags.size(); i++) {
      groups.get(i % groups.size()).add(new StringField("tag", tags.get(i), Field.Store.NO));
    }
    var documents = new ArrayList<Document>();
    documents.add(vector);
    documents.addAll(Collections.nCopies(tags.size(), new Document()));
    documents.addAll(groups);
    documents.addAll(Collections.nCopies(tags.size(), vector));
    documents.addAll(groups);
    int levels = Integer.SIZE - Integer.numberOfLeadingZeros(tags.size());
    assertOrdinalBudget(
        "short prefix followed by exhaustion", documents, tags, 0, 2 * levels * tags.size() + 8);
  }

  @Test
  public void visitTermSet_overlappingAndBackwardPostings_preservesTermOrder() throws IOException {
    // The first term exhausts the vectors. Later terms revisit the first and last vectors,
    // start inside already visited gaps, and share both vector and nonvector postings.
    var postings =
        List.of(
            List.of(23),
            List.of(1, 2, 8, 21),
            List.of(0, 7, 8, 20, 21, 22),
            List.of(5, 6, 8, 11, 12, 21),
            List.of(2, 6, 7, 10, 13));
    var vectorDocs = List.of(1, 2, 6, 8, 13, 21);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int id = 0; id <= 23; id++) {
        var doc = new Document();
        if (vectorDocs.contains(id)) {
          doc.add(new KnnByteVectorField("byte", new byte[] {1}));
          doc.add(new KnnFloatVectorField("float", new float[] {1}));
        }
        for (int tag = 0; tag < postings.size(); tag++) {
          if (postings.get(tag).contains(id)) {
            doc.add(new StringField("tag", Integer.toString(tag), Field.Store.NO));
          }
        }
        writer.addDocument(doc);
      }
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = reader.leaves().getFirst().reader();
        var tags =
            IntStream.range(0, postings.size())
                .mapToObj(i -> new BytesRef(Integer.toString(i)))
                .toList();
        var query = new TermInSetQuery("tag", tags);
        var all = postings.stream().flatMap(List::stream).toList();
        var actual = new ArrayList<Integer>();
        CandidateFilter.visitTermSet(leaf, query, null, null, actual::add);
        assertThat(actual).containsExactlyElementsIn(all).inOrder();
        var expected = all.stream().filter(vectorDocs::contains).toList();
        for (var values :
            List.of(leaf.getByteVectorValues("byte"), leaf.getFloatVectorValues("float"))) {
          actual.clear();
          CandidateFilter.visitTermSet(leaf, query, null, values, actual::add);
          assertThat(actual).containsExactlyElementsIn(expected).inOrder();
        }
      }
    }
  }

  @Test
  public void count_firstLeafLowersRemainingTarget_countsNextSparseLeafWithoutBitmap()
      throws IOException {
    var tags = orderedTags(32);
    var query = new TermInSetQuery("tag", tags.stream().map(BytesRef::new).toList());
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      var first = vectorDocument();
      first.add(new StringField("tag", tags.getFirst(), Field.Store.NO));
      writer.addDocument(first);
      writer.commit();
      int groups = 640;
      int expected = 1 + 2 * groups;
      for (int i = 0; i < 3 * groups; i++) {
        var doc = taggedDocument(tags.get(i % tags.size()));
        if (i % 3 != 0) {
          doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
        }
        writer.addDocument(doc);
      }
      try (var reader = DirectoryReader.open(writer)) {
        assertThat(reader.leaves()).hasSize(2);
        var searcher = new IndexSearcher(reader);
        assertThat(count(searcher, query, Long.MAX_VALUE))
            .isEqualTo(new TotalHits(expected, TotalHits.Relation.EQUAL_TO));
        var larger = count(searcher, query, 1026);
        assertThat(larger.relation()).isEqualTo(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);
        assertThat(larger.value()).isAtLeast(1026L);
        assertThat(larger.value()).isAtMost((long) expected);
        try (var competing = new DeepStreamMemory()) {
          competing.reserve(DeepStreamMemory.LIMIT);
          // The first leaf has a cheap postings lead. The second now needs only 1024 hits.
          var bounded = count(searcher, query, 1025);
          assertThat(bounded.relation()).isEqualTo(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);
          assertThat(bounded.value()).isAtLeast(1025L);
          assertThat(bounded.value()).isAtMost((long) expected);
        }
      }
    }
  }

  private static List<String> orderedTags(int size) {
    // All labels have the same width so their lexical and numeric orders agree.
    return IntStream.range(1000, 1000 + size).mapToObj(Integer::toString).toList();
  }

  private static Document taggedDocument(List<String> tags) {
    var doc = new Document();
    tags.forEach(tag -> doc.add(new StringField("tag", tag, Field.Store.NO)));
    return doc;
  }

  private static Document taggedDocument(String tag) {
    return taggedDocument(List.of(tag));
  }

  private static Document vectorDocument() {
    var doc = new Document();
    doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
    return doc;
  }

  private static void assertOrdinalBudget(
      String workload, List<Document> documents, List<String> tags, int expectedHits, int maxReads)
      throws IOException {
    var query = new TermInSetQuery("tag", tags.stream().map(BytesRef::new).toList());
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocuments(documents);
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = reader.leaves().getFirst().reader();
        var reads = new AtomicInteger();
        leaf.incRef();
        try (var observed =
            new FilterLeafReader(leaf) {
              @Override
              public ByteVectorValues getByteVectorValues(String field) throws IOException {
                var values = super.getByteVectorValues(field);
                return new ByteVectorValues() {
                  @Override
                  public int size() {
                    return values.size();
                  }

                  @Override
                  public int dimension() {
                    return values.dimension();
                  }

                  @Override
                  public DocIndexIterator iterator() {
                    return values.iterator();
                  }

                  @Override
                  public int ordToDoc(int ordinal) {
                    reads.incrementAndGet();
                    return values.ordToDoc(ordinal);
                  }

                  @Override
                  public byte[] vectorValue(int ordinal) {
                    throw new AssertionError("count read a vector");
                  }

                  @Override
                  public ByteVectorValues copy() {
                    throw new AssertionError("count copied vector values");
                  }
                };
              }

              @Override
              public CacheHelper getCoreCacheHelper() {
                return null;
              }

              @Override
              public CacheHelper getReaderCacheHelper() {
                return null;
              }
            }) {
          assertThat(count(new IndexSearcher(observed), query, 1001))
              .isEqualTo(new TotalHits(expectedHits, TotalHits.Relation.EQUAL_TO));
          assertWithMessage(workload).that(reads.get()).isGreaterThan(0);
          assertWithMessage(workload).that(reads.get()).isAtMost(maxReads);
        }
      }
    }
  }

  @Test
  public void count_lowerBoundStringInOnSparseVectors_skipsNonvectorPostings() throws IOException {
    var tagOnly = new Document();
    tagOnly.add(new StringField("tag", "common", Field.Store.NO));
    var vector = new Document();
    vector.add(new StringField("tag", "common", Field.Store.NO));
    vector.add(new StringField("tag", "other", Field.Store.NO));
    vector.add(new KnnByteVectorField("v", new byte[] {1, 0}));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocuments(Collections.nCopies(32_768, tagOnly));
      writer.addDocument(vector);
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var in = new TermInSetQuery("tag", List.of(new BytesRef("common"), new BytesRef("other")));
        var expected = new TotalHits(1, TotalHits.Relation.EQUAL_TO);
        var work = new AtomicInteger();
        searcher.setTimeout(
            () -> {
              work.incrementAndGet();
              return false;
            });
        assertThat(count(searcher, in, Long.MAX_VALUE)).isEqualTo(expected);

        work.set(0);
        assertThat(count(searcher, in, 1001)).isEqualTo(expected);

        assertThat(work.get()).isAtMost(16);
      }
    }
  }

  @Test
  public void count_laterTermMatchesEarlierSparseVectors_countsDistinctLiveDocuments()
      throws IOException {
    var match = new Document();
    match.add(new StringField("tag", "z", Field.Store.NO));
    match.add(new StringField("tag", "zz", Field.Store.NO));
    match.add(new KnnByteVectorField("v", new byte[] {1, 0}));
    match.add(new KnnFloatVectorField("float", new float[] {1, 0}));
    var deleted = new Document();
    deleted.add(new StringField("tag", "z", Field.Store.NO));
    deleted.add(new StringField("id", "deleted", Field.Store.NO));
    deleted.add(new KnnByteVectorField("v", new byte[] {1, 0}));
    deleted.add(new KnnFloatVectorField("float", new float[] {1, 0}));
    var tagOnly = new Document();
    tagOnly.add(new StringField("tag", "a", Field.Store.NO));
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      writer.addDocuments(List.of(match, deleted, tagOnly));
      writer.commit();
      writer.deleteDocuments(new Term("id", "deleted"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var in =
            new TermInSetQuery(
                "tag", List.of(new BytesRef("a"), new BytesRef("z"), new BytesRef("zz")));
        var expected = new TotalHits(1, TotalHits.Relation.EQUAL_TO);

        assertThat(count(searcher, in, Long.MAX_VALUE)).isEqualTo(expected);
        assertThat(count(searcher, in, 1001)).isEqualTo(expected);
        assertThat(StreamingMatchCount.count(searcher, "float", VectorEncoding.FLOAT32, in, 1001))
            .isEqualTo(expected);
      }
    }
  }

  @Test
  public void count_wideStringInOverSparseVectors_seeksWithoutCopyingVectorReaders()
      throws IOException {
    var earlier = new Document();
    earlier.add(new StringField("tag", "z", Field.Store.NO));
    earlier.add(new KnnFloatVectorField("v", new float[1024]));
    var untaggedVector = new Document();
    untaggedVector.add(new KnnFloatVectorField("v", new float[1024]));
    var later = new Document();
    later.add(new StringField("tag", "y", Field.Store.NO));
    later.add(new KnnFloatVectorField("v", new float[1024]));
    var tags = IntStream.range(0, 16_384).mapToObj(i -> "a" + i).toList();
    var tagOnly =
        tags.stream()
            .map(
                tag -> {
                  var doc = new Document();
                  doc.add(new StringField("tag", tag, Field.Store.NO));
                  return doc;
                })
            .toList();
    var deletedTags = IntStream.range(1000, 1128).mapToObj(i -> "b" + i).toList();
    var deletedVectors =
        deletedTags.stream()
            .map(
                tag -> {
                  var doc = new Document();
                  doc.add(new StringField("tag", tag, Field.Store.NO));
                  doc.add(new StringField("id", "deleted", Field.Store.NO));
                  doc.add(new KnnFloatVectorField("v", new float[1024]));
                  return doc;
                })
            .toList();
    var terms =
        Stream.of(tags.stream(), deletedTags.stream(), Stream.of("y", "z"))
            .flatMap(stream -> stream)
            .map(BytesRef::new)
            .toList();
    var query = new TermInSetQuery("tag", terms);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(earlier);
      writer.addDocuments(Collections.nCopies(1024, untaggedVector));
      writer.addDocuments(tagOnly);
      writer.addDocuments(deletedVectors);
      writer.addDocument(later);
      writer.forceMerge(1);
      writer.commit();
      writer.deleteDocuments(new Term("id", "deleted"));
      try (var reader = DirectoryReader.open(writer)) {
        var expected = new TotalHits(2, TotalHits.Relation.EQUAL_TO);
        assertThat(
                StreamingMatchCount.count(
                    new IndexSearcher(reader), "v", VectorEncoding.FLOAT32, query, Long.MAX_VALUE))
            .isEqualTo(expected);
        var leaf = reader.leaves().getFirst().reader();
        var values = leaf.getFloatVectorValues("v");
        var copies = new AtomicInteger();
        var ordinalReads = new AtomicInteger();
        var observedValues =
            mock(
                FloatVectorValues.class,
                withSettings().stubOnly().defaultAnswer(delegatesTo(values)));
        doAnswer(
                call -> {
                  copies.incrementAndGet();
                  return values.copy();
                })
            .when(observedValues)
            .copy();
        doAnswer(
                call -> {
                  ordinalReads.incrementAndGet();
                  return values.ordToDoc(call.getArgument(0));
                })
            .when(observedValues)
            .ordToDoc(anyInt());
        leaf.incRef();
        try (var observed =
            new FilterLeafReader(leaf) {
              @Override
              public FloatVectorValues getFloatVectorValues(String field) {
                return observedValues;
              }

              @Override
              public CacheHelper getCoreCacheHelper() {
                return null;
              }

              @Override
              public CacheHelper getReaderCacheHelper() {
                return null;
              }
            }) {
          assertThat(
                  StreamingMatchCount.count(
                      new IndexSearcher(observed), "v", VectorEncoding.FLOAT32, query, 1001))
              .isEqualTo(expected);
          assertThat(copies.get()).isEqualTo(0);
          assertWithMessage("ordinal lookups across the shared gap and consecutive deleted vectors")
              .that(ordinalReads.get())
              .isAtMost(2 * deletedTags.size() + 128);
        }
      }
    }
  }

  @Test
  public void count_sparseVectorAndTermIteratorsNeverMeet_stillChecksDeadline() throws IOException {
    var tagOnly = new Document();
    tagOnly.add(new StringField("tag", "common", Field.Store.NO));
    var vector = new Document();
    vector.add(new KnnByteVectorField("v", new byte[] {1, 0}));
    var interleaved =
        Collections.nCopies(4096, List.of(tagOnly, vector)).stream().flatMap(List::stream).toList();
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocuments(interleaved);
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var in = new TermInSetQuery("tag", List.of(new BytesRef("common"), new BytesRef("absent")));
        assertThat(count(searcher, in, 2)).isEqualTo(new TotalHits(0, TotalHits.Relation.EQUAL_TO));
        var work = new AtomicInteger();
        searcher.setTimeout(() -> work.incrementAndGet() >= 5);

        assertThrows(DeadlineExceededException.class, () -> count(searcher, in, 2));
      }
    }
  }

  @Test
  public void count_lowerBoundOnPartialPointRange_stopsAfterConfirmingEveryVector()
      throws IOException {
    var vector = new Document();
    vector.add(new LongPoint("price", 0));
    vector.add(new KnnByteVectorField("v", new byte[] {1, 0}));
    var pointOnly = new Document();
    pointOnly.add(new LongPoint("price", 10));
    var outside = new Document();
    outside.add(new LongPoint("price", 100));
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      writer.addDocument(vector);
      writer.addDocuments(Collections.nCopies(32_768, pointOnly));
      writer.addDocument(outside);
      writer.commit();
      writer.addDocument(vector);
      writer.commit();
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var range = LongPoint.newRangeQuery("price", 0, 10);
        var expected = new TotalHits(2, TotalHits.Relation.EQUAL_TO);
        var work = new AtomicInteger();
        searcher.setTimeout(
            () -> {
              work.incrementAndGet();
              return false;
            });
        assertThat(count(searcher, range, Long.MAX_VALUE)).isEqualTo(expected);
        assertThat(count(searcher, range, 1))
            .isEqualTo(new TotalHits(1, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));

        work.set(0);
        assertThat(count(searcher, range, 1001)).isEqualTo(expected);

        assertThat(work.get()).isAtMost(20);
      }
    }
  }

  @Test
  public void count_lowerBoundOnSparseVectorsWithWholeLeafRange_usesSegmentCount()
      throws IOException {
    var pointOnly = new Document();
    pointOnly.add(new LongPoint("price", 10));
    var vector = new Document();
    vector.add(new LongPoint("price", 20));
    vector.add(new KnnByteVectorField("v", new byte[] {1, 0}));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocuments(Collections.nCopies(32_768, pointOnly));
      writer.addDocument(vector);
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var range = LongPoint.newRangeQuery("price", 10, 20);
        var expected = new TotalHits(1, TotalHits.Relation.EQUAL_TO);
        var work = new AtomicInteger();
        searcher.setTimeout(
            () -> {
              work.incrementAndGet();
              return false;
            });

        assertThat(count(searcher, range, Long.MAX_VALUE)).isEqualTo(expected);
        work.set(0);
        assertThat(count(searcher, range, 1001)).isEqualTo(expected);
        assertThat(work.get()).isAtMost(12);
      }
    }
  }

  @Test
  public void count_smallLowerBoundOutOfBroadPointRange_stopsBeforeMaterializingRange()
      throws IOException {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      int docs = 16_384;
      var doc = new Document();
      doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
      var price = new LongPoint("price", 0);
      doc.add(price);
      for (int i = 0; i < docs; i++) {
        price.setLongValue(i);
        writer.addDocument(doc);
      }
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var range = LongPoint.newRangeQuery("price", 0, docs - 2);
        var work = new AtomicInteger();
        searcher.setTimeout(
            () -> {
              work.incrementAndGet();
              return false;
            });

        assertThat(count(searcher, range, 2).value()).isAtLeast(2L);
        assertThat(work.get()).isAtMost(16);
        assertThat(count(searcher, range, Long.MAX_VALUE).value()).isEqualTo(docs - 1L);

        var excludesFirst = LongPoint.newRangeQuery("price", 1, docs - 1);
        work.set(0);
        assertThat(count(searcher, excludesFirst, 2).value()).isAtLeast(2L);
        assertThat(work.get()).isAtMost(16);
        work.set(0);
        var oneWalk =
            PointMembership.compile(
                reader.leaves().getFirst().reader(),
                (PointRangeQuery) excludesFirst,
                searcher.getTimeout());
        oneWalk.test(new int[] {0}, new boolean[1]);
        int checksForOneWalk = work.getAndSet(0);
        assertThat(count(searcher, excludesFirst, Long.MAX_VALUE).value()).isEqualTo(docs - 1L);
        assertWithMessage("exact count visits the point tree once")
            .that(work.get())
            .isAtMost(checksForOneWalk + Math.ceilDiv(docs, 256) + 8);

        var excludesFirstBatch = LongPoint.newRangeQuery("price", 256, docs - 1);
        var pointsAfterFirstBatch =
            LongPoint.newSetQuery("price", IntStream.range(256, docs).mapToLong(i -> i).toArray());
        var compound =
            new BooleanQuery.Builder()
                .add(excludesFirst, BooleanClause.Occur.FILTER)
                .add(new FieldExistsQuery("v"), BooleanClause.Occur.FILTER)
                .build();
        assertEarlyLowerBound(searcher, work, excludesFirstBatch, docs - 256);
        assertEarlyLowerBound(searcher, work, compound, docs - 1);
        // A broad numeric set must prepare its query values, but should visit only enough points
        // to confirm the threshold. Compare the full-count and lower-bound work directly.
        work.set(0);
        assertThat(count(searcher, pointsAfterFirstBatch, Long.MAX_VALUE).value())
            .isEqualTo(docs - 256);
        int fullCountWork = work.getAndSet(0);
        assertThat(count(searcher, pointsAfterFirstBatch, 2).value()).isEqualTo(2);
        assertThat(work.get()).isLessThan(fullCountWork);
      }
    }
  }

  private static void assertEarlyLowerBound(
      IndexSearcher searcher, AtomicInteger work, Query query, long expected) throws IOException {
    assertThat(count(searcher, query, Long.MAX_VALUE).value()).isEqualTo(expected);
    work.set(0);
    assertThat(count(searcher, query, 2).value()).isAtLeast(2L);
    assertThat(work.get()).isAtMost(24);
  }

  @Test
  public void count_broadTermSetWithSmallThreshold_worksWithoutBitmapCapacity() throws IOException {
    var labels = IntStream.range(0, 17).mapToObj(i -> new BytesRef(Integer.toString(i))).toList();
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int i = 0; i < 16_384; i++) {
        var doc = new Document();
        doc.add(new KnnByteVectorField("v", new byte[] {1, 0}));
        doc.add(new StringField("tag", labels.get(i % 17), Field.Store.NO));
        doc.add(new StringField("common", "all", Field.Store.NO));
        if (i < 64 && i % 17 == 0) {
          doc.add(new StringField("group", "selected", Field.Store.NO));
        }
        if (i < 257) {
          doc.add(new StringField("otherGroup", "selected", Field.Store.NO));
        }
        writer.addDocument(doc);
      }
      writer.forceMerge(1);
      try (var reader = DirectoryReader.open(writer);
          var competing = new DeepStreamMemory()) {
        var searcher = new IndexSearcher(reader);
        var control = new TermInSetQuery("tag", labels.subList(0, 16));
        var all = new TermInSetQuery("tag", labels);
        var compound =
            new BooleanQuery.Builder()
                .add(new TermQuery(new Term("group", "selected")), BooleanClause.Occur.FILTER)
                .add(all, BooleanClause.Occur.FILTER)
                .build();
        assertThat(count(searcher, all, Long.MAX_VALUE).value()).isEqualTo(16_384L);
        assertThat(count(searcher, compound, Long.MAX_VALUE).value()).isEqualTo(4L);
        var work = new AtomicInteger();
        searcher.setTimeout(
            () -> {
              work.incrementAndGet();
              return false;
            });
        var common =
            new TermInSetQuery("common", List.of(new BytesRef("all"), new BytesRef("absent")));
        var smallCompound =
            new BooleanQuery.Builder()
                .add(common, BooleanClause.Occur.FILTER)
                .add(new TermQuery(new Term("group", "selected")), BooleanClause.Occur.FILTER)
                .build();
        var expected = new TotalHits(4, TotalHits.Relation.EQUAL_TO);
        assertThat(count(searcher, smallCompound, Long.MAX_VALUE)).isEqualTo(expected);
        work.set(0);
        assertThat(count(searcher, smallCompound, 5)).isEqualTo(expected);
        assertThat(work.get()).isAtMost(24);

        var twoBatches =
            new BooleanQuery.Builder()
                .add(common, BooleanClause.Occur.FILTER)
                .add(new TermQuery(new Term("otherGroup", "selected")), BooleanClause.Occur.FILTER)
                .build();
        work.set(0);
        assertThat(count(searcher, twoBatches, 300))
            .isEqualTo(new TotalHits(257, TotalHits.Relation.EQUAL_TO));
        assertThat(work.get()).isAtMost(24);

        competing.reserve(DeepStreamMemory.LIMIT - 1024);
        assertThat(count(searcher, control, 2).value()).isAtLeast(2L);
        work.set(0);
        assertThat(count(searcher, all, 2).value()).isAtLeast(2L);
        assertThat(work.get()).isAtMost(16);
        assertThat(count(searcher, compound, 2))
            .isEqualTo(new TotalHits(2, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));
      }
    }
  }

  @Test
  public void count_pointRangeLowerBound_countsOnlyDistinctLiveDocumentsWithVectors()
      throws IOException {
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      var missingVector = new Document();
      missingVector.add(new LongPoint("price", 1));
      writer.addDocument(missingVector);
      var deleted = new Document();
      deleted.add(new StringField("state", "deleted", Field.Store.NO));
      deleted.add(new KnnByteVectorField("v", new byte[] {1, 0}));
      deleted.add(new LongPoint("price", 2));
      writer.addDocument(deleted);
      var match = new Document();
      match.add(new KnnByteVectorField("v", new byte[] {1, 0}));
      match.add(new LongPoint("price", 3));
      match.add(new LongPoint("price", 4));
      writer.addDocument(match);
      writer.commit();
      writer.deleteDocuments(new Term("state", "deleted"));

      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var range = LongPoint.newRangeQuery("price", 1, 3);
        var multivaluedRange = LongPoint.newRangeQuery("price", 2, 4);

        assertThat(count(searcher, range, 2))
            .isEqualTo(new TotalHits(1, TotalHits.Relation.EQUAL_TO));
        assertThat(count(searcher, multivaluedRange, 2))
            .isEqualTo(new TotalHits(1, TotalHits.Relation.EQUAL_TO));
        assertThat(count(searcher, multivaluedRange, 1))
            .isEqualTo(new TotalHits(1, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));
      }
    }
  }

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
        assertThat(count(searcher, tags, 5))
            .isEqualTo(new TotalHits(4, TotalHits.Relation.EQUAL_TO));
        assertThat(count(searcher, tags, 2))
            .isEqualTo(new TotalHits(2, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO));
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
