package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.Assert.assertThrows;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.VectorStreamResourceLimitException;
import com.xgen.mongot.index.query.operators.ApproximateVectorSearchCriteria;
import com.xgen.mongot.index.query.operators.StreamingOptions;
import java.io.IOException;
import java.lang.ref.Reference;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.MultiReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonDocument;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

public class RankedVectorCursorResourceTest {
  @Test
  public void open_wideVectorsWithOneMatchingSegment_underMemoryPressureDrains() throws Exception {
    var target = new float[1024];
    target[0] = 1;
    var filter = new TermQuery(new Term("brand", "selected"));
    var settings = options("{initialScoreBudget:1,lookaheadHits:1}");
    try (var otherDir = new ByteBuffersDirectory();
        var selectedDir = new ByteBuffersDirectory();
        var otherWriter = new IndexWriter(otherDir, new IndexWriterConfig());
        var selectedWriter = new IndexWriter(selectedDir, new IndexWriterConfig())) {
      var doc = new Document();
      doc.add(new KnnFloatVectorField("v", target, VectorSimilarityFunction.EUCLIDEAN));
      otherWriter.addDocument(doc);
      doc.add(new StringField("brand", "selected", Field.Store.NO));
      selectedWriter.addDocument(doc);
      try (var other = DirectoryReader.open(otherWriter);
          var selected = DirectoryReader.open(selectedWriter);
          var reader = repeatReader(other, 255);
          var combined = new MultiReader(new IndexReader[] {reader, selected}, false);
          var competing = new DeepStreamMemory()) {
        competing.reserve(DeepStreamMemory.LIMIT - (4L << 20));
        try (var control =
            RankedVectorCursor.open(new IndexSearcher(selected), "v", target, filter, settings)) {
          assertThat(control.poll(2, 8).hits()).containsExactly(new RankedVectorCursor.Hit(0, 1));
        }
        try (var cursor =
            RankedVectorCursor.open(new IndexSearcher(combined), "v", target, filter, settings)) {
          assertThat(cursor.poll(1, 8).hits()).containsExactly(new RankedVectorCursor.Hit(255, 1));
          assertThat(cursor.poll(1, 8)).isEqualTo(new RankedVectorCursor.Batch(List.of(), true));
        }
      }
    }
    try (var capacity = new DeepStreamMemory()) {
      capacity.reserve(DeepStreamMemory.LIMIT);
    }
  }

  @Test
  public void open_exactInLeadUnderMemoryPressure_doesNotAllocateMembershipBitmap()
      throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      var otherDoc = new Document();
      otherDoc.add(new StringField("brand", "other", Field.Store.NO));
      for (int i = 0; i < 8191; i++) {
        writer.addDocument(otherDoc);
      }
      var vectorDoc = new Document();
      vectorDoc.add(new KnnFloatVectorField("v", TARGET));
      vectorDoc.add(new StringField("brand", "rare", Field.Store.NO));
      writer.addDocument(vectorDoc);
      writer.forceMerge(1);

      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var settings = options("{maxCachedNodes:1,initialScoreBudget:1,lookaheadHits:1}");
        var term = new TermQuery(new Term("brand", "rare"));
        var terms = new java.util.ArrayList<BytesRef>();
        terms.add(new BytesRef("rare"));
        IntStream.range(0, 16).mapToObj(i -> new BytesRef("absent-" + i)).forEach(terms::add);
        var in = new TermInSetQuery("brand", terms);
        assertThat(searcher.count(in)).isEqualTo(searcher.count(term));
        long baseline;
        try (var cursor = RankedVectorCursor.open(searcher, "v", TARGET, term, settings)) {
          baseline = cursor.explanation(false, false).getNumber("reservedMemoryBytes").longValue();
        }

        try (var other = new DeepStreamMemory()) {
          other.reserve(DeepStreamMemory.LIMIT - baseline - 512);
          try (var cursor = RankedVectorCursor.open(searcher, "v", TARGET, term, settings)) {
            assertThat(cursor.poll(1, 10).hits())
                .containsExactly(new RankedVectorCursor.Hit(8191, 1f));
          }
          try (var cursor = RankedVectorCursor.open(searcher, "v", TARGET, in, settings)) {
            assertThat(cursor.poll(1, 10).hits())
                .containsExactly(new RankedVectorCursor.Hit(8191, 1f));
            assertThat(cursor.poll(1, 10).exhausted()).isTrue();
          }
        }

        var excluded =
            new BooleanQuery.Builder()
                .add(in, BooleanClause.Occur.FILTER)
                .add(term, BooleanClause.Occur.MUST_NOT)
                .build();
        assertThat(searcher.count(excluded)).isEqualTo(0);
        try (var cursor = RankedVectorCursor.open(searcher, "v", TARGET, excluded, settings)) {
          assertThat(cursor.poll(1, 10)).isEqualTo(new RankedVectorCursor.Batch(List.of(), true));
        }
      }
    }
  }

  @Test
  public void open_absentRequiredTermAndWideInUnderMemoryPressure_returnsEmpty() throws Exception {
    var searcher = new IndexSearcher(afterMerge);
    var settings = options("{maxCachedNodes:1,initialScoreBudget:1,lookaheadHits:1}");
    var required = new TermQuery(new Term("brand", "absent"));
    var in =
        new TermInSetQuery(
            "brand", IntStream.range(0, 17).mapToObj(i -> new BytesRef("label-" + i)).toList());
    var filter =
        new BooleanQuery.Builder()
            .add(in, BooleanClause.Occur.FILTER)
            .add(required, BooleanClause.Occur.FILTER)
            .build();
    long baselineCharge;
    try (var baseline = RankedVectorCursor.open(searcher, "v", TARGET, required, settings)) {
      baselineCharge =
          baseline.explanation(false, false).getNumber("reservedMemoryBytes").longValue();
    }
    try (var other = new DeepStreamMemory()) {
      other.reserve(DeepStreamMemory.LIMIT - baselineCharge - 1024);
      try (var cursor = RankedVectorCursor.open(searcher, "v", TARGET, filter, settings)) {
        assertThat(cursor.poll(1, 1)).isEqualTo(new RankedVectorCursor.Batch(List.of(), true));
        assertThat(cursor.cachedNodes()).isEqualTo(0);
      }
    }
  }

  private static final float[] TARGET = {1, 0};
  @ClassRule public static final TemporaryFolder temp = new TemporaryFolder();
  private static final int FANOUT_LEAF_SIZE = 8192;
  private static final ByteBuffersDirectory fanoutDirectory = new ByteBuffersDirectory();
  private static DirectoryReader beforeMerge;
  private static DirectoryReader afterMerge;

  @BeforeClass
  public static void buildFanoutReaders() throws Exception {
    try (var writer = new IndexWriter(fanoutDirectory, new IndexWriterConfig())) {
      addVectors(writer, FANOUT_LEAF_SIZE, new BytesRef("label-0"));
      writer.commit();
      addVectors(writer, FANOUT_LEAF_SIZE, new BytesRef("label-0"));
      beforeMerge = DirectoryReader.open(writer);
      writer.forceMerge(1);
      afterMerge = DirectoryReader.open(writer);
    }
  }

  @AfterClass
  public static void closeFanoutReaders() throws IOException {
    org.apache.lucene.util.IOUtils.close(beforeMerge, afterMerge, fanoutDirectory);
  }

  private static StreamingOptions options(String stream) throws Exception {
    var query =
        VectorSearchQuery.fromBson(
            BsonDocument.parse("{index:'test',path:'v',queryVector:[1,0],stream:" + stream + "}"));
    return ((ApproximateVectorSearchCriteria) query.criteria()).streaming().orElseThrow();
  }

  private static void indexVectors(ByteBuffersDirectory directory, int count) throws Exception {
    indexVectors(directory, count, new BytesRef("label-0"));
  }

  private static void indexVectors(ByteBuffersDirectory directory, int count, BytesRef brand)
      throws Exception {
    try (var writer = new IndexWriter(directory, new IndexWriterConfig())) {
      addVectors(writer, count, brand);
      writer.forceMerge(1);
    }
  }

  private static void addVectors(IndexWriter writer, int count, BytesRef brand) throws IOException {
    for (int i = 0; i < count; i++) {
      var doc = new Document();
      doc.add(new KnnFloatVectorField("v", new float[] {i, 0}));
      doc.add(new StringField("brand", brand, Field.Store.NO));
      writer.addDocument(doc);
    }
  }

  @Test
  public void poll_defaultStreamWithoutScratch_drainsBelowPreviousLimit() throws Exception {
    // One leaf large enough to exceed the shipped 8,192-entry hot queue, yet well below
    // the previous 250,000-discovery limit. Use the same pinned-reader API as the paged stage.
    int size = 24_000;
    String previousScratch = System.clearProperty("mongot.vectorStream.scratchPath");
    String previousCapacity = System.clearProperty("mongot.vectorStream.queueEntries");
    try (var dir = new ByteBuffersDirectory()) {
      indexVectors(dir, size);
      try (var reader = DirectoryReader.open(dir);
          var cursor =
              new StreamingKnnQuery.Floats("v", TARGET, 256, null, options("true"))
                  .openOnPinnedReader(new IndexSearcher(reader))) {
        var seen = new java.util.BitSet(size);
        for (int page = 0; page < size; page++) {
          var batch = cursor.poll(100, 256);
          for (var hit : batch.hits()) {
            assertThat(hit.doc()).isAtLeast(0);
            assertThat(hit.doc()).isLessThan(size);
            assertThat(seen.get(hit.doc())).isFalse();
            seen.set(hit.doc());
          }
          if (batch.exhausted()) {
            break;
          }
        }
        assertThat(seen.cardinality()).isEqualTo(size);
        assertThat(cursor.poll(1, 1).exhausted()).isTrue();
      }
    } finally {
      restoreProperty("mongot.vectorStream.scratchPath", previousScratch);
      restoreProperty("mongot.vectorStream.queueEntries", previousCapacity);
    }
  }

  @Test
  public void open_absentAndExactScanLeavesUnderMemoryPressure_returnsOneMatch() throws Exception {
    try (var directory = new ByteBuffersDirectory()) {
      indexVectors(directory, 1, new BytesRef("rare"));
      try (var matching = DirectoryReader.open(directory);
          var reader =
              new MultiReader(new IndexReader[] {afterMerge, afterMerge, matching}, false);
          var other = new DeepStreamMemory()) {
        var term = new TermQuery(new Term("brand", "rare"));
        var settings = options("{initialScoreBudget:1,lookaheadHits:1}");
        var stream = new StreamingKnnQuery.Floats("v", TARGET, 256, term, settings);
        var searcher = new IndexSearcher(reader);
        RankedVectorCursor.Batch expected;
        try (var legacy =
            RankedVectorCursor.open(searcher, "v", TARGET, term, StreamingOptions.defaults())) {
          var control = legacy.poll(2, 10);
          assertThat(control.exhausted()).isTrue();
          assertThat(control.hits()).hasSize(1);
          assertThat(control.hits().getFirst().doc()).isEqualTo(2 * afterMerge.maxDoc());
          expected = control;
        }
        other.reserve(DeepStreamMemory.LIMIT - (32L << 10));
        assertThat(stream.countMatches(searcher, Long.MAX_VALUE).value()).isEqualTo(1);

        try (var cursor = stream.openOnPinnedReader(searcher)) {
          assertThat(cursor.poll(2, 10)).isEqualTo(expected);
        }
        var unfiltered = new StreamingKnnQuery.Floats("v", TARGET, 256, null, settings);
        assertThrows(
            VectorStreamResourceLimitException.class,
            () -> unfiltered.openOnPinnedReader(searcher));
        try (var cursor = stream.openOnPinnedReader(searcher)) {
          assertThat(cursor.poll(2, 10)).isEqualTo(expected);
        }
      }
    }
  }

  @Test
  public void open_oneDiscoveryAcrossManyLeaves_admitsAndReturnsOneHit() throws Exception {
    assertThat(assertFirstPageAcrossManyLeaves("{maxCachedNodes:1}", true)).isEqualTo(1);
  }

  @Test
  public void open_defaultAcrossManyLeavesWithScratch_returnsFirstPage() throws Exception {
    assertFirstPageAcrossManyLeaves("true", true);
  }

  @Test
  public void open_defaultAcrossManyLeavesWithoutScratch_returnsFirstPage() throws Exception {
    assertFirstPageAcrossManyLeaves("true", false);
  }

  @Test
  public void open_oneStartupDiscoveryAcrossManyLeavesWithScratch_returnsFirstPage()
      throws Exception {
    assertFirstPageAcrossManyLeaves("{initialScoreBudget:1}", true);
  }

  @Test
  public void open_oneStartupDiscoveryAcrossManyLeavesWithoutScratch_returnsFirstPage()
      throws Exception {
    assertFirstPageAcrossManyLeaves("{initialScoreBudget:1}", false);
  }

  private static int assertFirstPageAcrossManyLeaves(String stream, boolean scratch)
      throws Exception {
    String key = "mongot.vectorStream.scratchPath";
    String previousPath = System.getProperty(key);
    // Merging changes only the segment layout. Repeat each snapshot to exercise per-leaf
    // allocations at production queue sizes with the same 1,638,400 logical vectors.
    try (var compact = repeatReader(afterMerge, 100);
        var fragmented = repeatReader(beforeMerge, 100)) {
      restoreProperty(key, scratch ? temp.getRoot().toPath().resolve("scratch").toString() : null);
      assertThat(compact.maxDoc()).isEqualTo(fragmented.maxDoc());
      assertThat(compact.leaves()).hasSize(100);
      assertThat(fragmented.leaves()).hasSize(200);
      var query = new StreamingKnnQuery.Floats("v", TARGET, 1, null, options(stream));
      assertFirstHit(compact, query);
      return assertFirstHit(fragmented, query);
    } finally {
      restoreProperty(key, previousPath);
    }
  }

  private static int assertFirstHit(IndexReader reader, StreamingKnnQuery.Floats query)
      throws IOException {
    try (var cursor = query.openOnPinnedReader(new IndexSearcher(reader))) {
      var hits = cursor.poll(1, 1).hits();

      assertThat(hits).hasSize(1);
      var hit = hits.getFirst();
      assertThat(hit.doc()).isAtLeast(0);
      assertThat(hit.doc()).isLessThan(reader.maxDoc());
      assertThat(hit.score())
          .isEqualTo(
              VectorSimilarityFunction.EUCLIDEAN.compare(
                  TARGET, new float[] {hit.doc() % FANOUT_LEAF_SIZE, 0}));
      return cursor.cachedNodes();
    }
  }

  private static MultiReader repeatReader(IndexReader reader, int count) throws IOException {
    var children = new IndexReader[count];
    Arrays.fill(children, reader);
    return new MultiReader(children, false);
  }

  private static void restoreProperty(String key, String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }

  @Test
  public void open_concurrentWideFilters_reservationsCoverRetainedHeap() throws Exception {
    // Separate heap, serial full GC, and a shared prebuilt query isolate retained cursor state
    // from unrelated tests and from transient BSON parsing / term construction.
    Path output = temp.newFile().toPath();
    var process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-preview",
                "-Xmx512m",
                "-XX:+UseSerialGC",
                "-Dmongot.vectorStream.scratchPath=" + temp.getRoot().toPath().resolve("scratch"),
                "-cp",
                System.getProperty("java.class.path"),
                org.junit.runner.JUnitCore.class.getName(),
                FilterHeapProbe.class.getName())
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      assertThat(process.waitFor(45, TimeUnit.SECONDS)).isTrue();
      assertWithMessage("%s", Files.readString(output)).that(process.exitValue()).isEqualTo(0);
    } finally {
      process.destroyForcibly();
      process.waitFor(5, TimeUnit.SECONDS);
    }
  }

  @RunWith(Parameterized.class)
  public static final class FilterHeapProbe {
    public enum FilterForm {
      IN,
      IN_ALL_TERMS_PRESENT,
      DISJUNCTION
    }

    @Parameterized.Parameters(
        name = "{4}, {0} terms, {1} three-byte prefix characters, {2} leaves, {3} cursors")
    public static List<Object[]> shapes() {
      return List.of(
          new Object[] {100_000, 0, 2, 6, FilterForm.IN},
          new Object[] {16, 0, 16, 8, FilterForm.IN},
          new Object[] {16, 0, 128, 4, FilterForm.IN_ALL_TERMS_PRESENT},
          new Object[] {15, 7200, 16, 8, FilterForm.IN},
          new Object[] {16, 7200, 16, 8, FilterForm.IN},
          new Object[] {17, 7200, 16, 8, FilterForm.IN},
          new Object[] {1024, 0, 16, 8, FilterForm.DISJUNCTION},
          new Object[] {4096, 0, 16, 8, FilterForm.DISJUNCTION});
    }

    @Parameterized.Parameter(0)
    public int termCount;

    @Parameterized.Parameter(1)
    public int prefixLength;

    @Parameterized.Parameter(2)
    public int leaves;

    @Parameterized.Parameter(3)
    public int cursorCount;

    @Parameterized.Parameter(4)
    public FilterForm form;

    @Test
    public void open_sharedPredicate_keepsAdmittedStateWithinReservations() throws Exception {
      String prefix = "漢".repeat(this.prefixLength) + "label-";
      var terms =
          IntStream.range(0, this.termCount).mapToObj(i -> new BytesRef(prefix + i)).toList();
      try (var dir = new ByteBuffersDirectory()) {
        if (this.form == FilterForm.IN_ALL_TERMS_PRESENT) {
          try (var writer = new IndexWriter(dir, new IndexWriterConfig())) {
            for (var term : terms) {
              addVectors(writer, 16, term);
            }
            writer.forceMerge(1);
          }
        } else {
          indexVectors(dir, 32, terms.getFirst());
        }
        try (var leaf = DirectoryReader.open(dir);
            var reader = repeatReader(leaf, this.leaves)) {
          checkHeap(new IndexSearcher(reader), terms);
        }
      }
    }

    private void checkHeap(IndexSearcher searcher, List<BytesRef> terms) throws Exception {
      int originalLimit = IndexSearcher.getMaxClauseCount();
      try {
        Query filter;
        if (this.form != FilterForm.DISJUNCTION) {
          filter =
              new IndexOrDocValuesQuery(
                  new TermInSetQuery("brand", terms),
                  SortedSetDocValuesField.newSlowSetQuery("brand", terms));
        } else {
          // The server supports an explicit maxClauseLimit above Lucene's default of 1024.
          IndexSearcher.setMaxClauseCount(Math.max(originalLimit, terms.size()));
          var disjunction = new BooleanQuery.Builder();
          for (var term : terms) {
            disjunction.add(new TermQuery(new Term("brand", term)), BooleanClause.Occur.SHOULD);
          }
          filter = disjunction.build();
        }
        measureRetainedState(searcher, terms, filter);
      } finally {
        IndexSearcher.setMaxClauseCount(originalLimit);
      }
    }

    private void measureRetainedState(IndexSearcher searcher, List<BytesRef> terms, Query filter)
        throws Exception {
      var config = options("{initialScoreBudget:1,lookaheadHits:1}");
      try (var warm = RankedVectorCursor.open(searcher, "v", TARGET, filter, config)) {
        assertThat(warm.poll(1, 4).hits()).hasSize(1);
      }
      var cursors = new ArrayList<RankedVectorCursor>();
      long before = usedHeapAfterCollection();
      @Var long reserved = 0;
      try {
        for (int i = 0; i < this.cursorCount; i++) {
          RankedVectorCursor cursor;
          try {
            cursor = RankedVectorCursor.open(searcher, "v", TARGET, filter, config);
          } catch (com.xgen.mongot.index.query.VectorStreamResourceLimitException limited) {
            if (this.form != FilterForm.DISJUNCTION || cursors.isEmpty()) {
              throw limited;
            }
            break;
          }
          cursors.add(cursor);
          assertThat(cursor.poll(1, 4).hits()).hasSize(1);
          reserved += cursor.explanation(false, false).getInt64("reservedMemoryBytes").getValue();
        }
        long retained = usedHeapAfterCollection() - before;
        assertThat(reserved).isAtMost(256L << 20);
        // Allow a fixed margin for VM noise, independent of terms, leaves and cursors.
        assertWithMessage(
                "terms=%s, first term bytes=%s, leaves=%s, cursors=%s, reserved=%s, retained=%s",
                terms.size(),
                terms.getFirst().length,
                this.leaves,
                cursors.size(),
                reserved,
                retained)
            .that(retained)
            .isAtMost(reserved + (8L << 20));
      } finally {
        Reference.reachabilityFence(terms);
        Reference.reachabilityFence(filter);
        org.apache.lucene.util.IOUtils.close(cursors);
      }
    }

    private static long usedHeapAfterCollection() {
      System.gc();
      var runtime = Runtime.getRuntime();
      return runtime.totalMemory() - runtime.freeMemory();
    }
  }
}
