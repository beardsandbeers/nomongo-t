package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.Assert.assertThrows;

import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.lucene.explain.information.SearchExplainInformationBuilder;
import com.xgen.mongot.index.lucene.explain.knn.VectorSearchExplainer;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.query.custom.MongotKnnFloatQuery;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.VectorStreamResourceLimitException;
import com.xgen.mongot.index.query.operators.ApproximateVectorSearchCriteria;
import com.xgen.mongot.index.query.operators.StreamingOptions;
import com.xgen.mongot.index.query.operators.VectorSearchOperator;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.mongot.util.bson.parser.BsonDocumentParser;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.MultiReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FilterWeight;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.hnsw.HnswGraph;
import org.bson.BsonDocument;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

public class RankedVectorCursorTest {
  private static final float[] TARGET = {99, 0};
  private static final StreamingOptions BUDGET = new StreamingOptions(2, 8, 2, 1, 500);
  private final ByteBuffersDirectory directory = new ByteBuffersDirectory();
  private DirectoryReader reader;
  private IndexSearcher searcher;
  @Rule public final TemporaryFolder temp = new TemporaryFolder();

  private static Lucene104Codec codecWithGraphThreshold(int threshold) {
    return new Lucene104Codec() {
      @Override
      public KnnVectorsFormat getKnnVectorsFormatForField(String field) {
        return new Lucene99HnswVectorsFormat(16, 100, threshold);
      }
    };
  }

  @Before
  public void setUp() throws IOException {
    // Exercise HNSW continuation even for these deliberately tiny test leaves.
    var config =
        new IndexWriterConfig()
            .setCodec(codecWithGraphThreshold(0))
            .setMergePolicy(NoMergePolicy.INSTANCE);
    try (var writer = new IndexWriter(this.directory, config)) {
      // Two graphs, vectors missing from some documents and one leaf without the field.
      for (int id = 0; id < 200; id++) {
        var doc = new Document();
        doc.add(new StringField("id", Integer.toString(id), Field.Store.NO));
        doc.add(new StringField("group", Integer.toString(id % 3), Field.Store.NO));
        doc.add(new LongPoint("price", id));
        doc.add(new LongPoint("offers", id));
        doc.add(new LongPoint("offers", 300 - id));
        doc.add(new NumericDocValuesField("price", id));
        if (id % 7 != 0) {
          doc.add(new KnnFloatVectorField("v", new float[] {id, 0}));
        }
        writer.addDocument(doc);
        if (id == 99 || id == 199) {
          writer.commit();
        }
      }
      writer.addDocument(new Document());
      writer.deleteDocuments(new Term("id", "100"));
      writer.commit();
    }
    this.reader = DirectoryReader.open(this.directory);
    this.searcher = new IndexSearcher(this.reader);
  }

  @After
  public void tearDown() throws IOException {
    this.reader.close();
    this.directory.close();
  }

  private static List<RankedVectorCursor.Hit> drain(RankedVectorCursor cursor, int page, int work)
      throws IOException {
    var all = new ArrayList<RankedVectorCursor.Hit>();
    for (int polls = 0; polls < 1000; polls++) {
      var batch = cursor.poll(page, work);
      all.addAll(batch.hits());
      if (batch.exhausted()) {
        return all;
      }
    }
    throw new AssertionError("Cursor did not exhaust");
  }

  private static Query priceRange() {
    return new IndexOrDocValuesQuery(
        LongPoint.newRangeQuery("price", 75, 125),
        NumericDocValuesField.newSlowRangeQuery("price", 75, 125));
  }

  /** Exhaustive reference using Lucene's live-doc query and retained vectors. */
  private List<RankedVectorCursor.Hit> exhaustive(Query filter) throws IOException {
    var weight =
        this.searcher.createWeight(
            this.searcher.rewrite(filter),
            org.apache.lucene.search.ScoreMode.COMPLETE_NO_SCORES,
            1);
    var hits = new ArrayList<RankedVectorCursor.Hit>();
    for (var leaf : this.reader.leaves()) {
      var vectors = leaf.reader().getFloatVectorValues("v");
      var scorer = weight.scorer(leaf);
      if (vectors == null || scorer == null) {
        continue;
      }
      var matches = org.apache.lucene.search.TwoPhaseIterator.unwrap(scorer.iterator());
      var docs =
          matches == null
              ? scorer.iterator()
              : org.apache.lucene.search.TwoPhaseIterator.asDocIdSetIterator(matches);
      var ords = vectors.iterator();
      var liveDocs = leaf.reader().getLiveDocs();
      for (int doc = ords.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = ords.nextDoc()) {
        if (docs.docID() < doc) {
          docs.advance(doc);
        }
        if (docs.docID() == doc && (liveDocs == null || liveDocs.get(doc))) {
          hits.add(
              new RankedVectorCursor.Hit(
                  leaf.docBase + doc,
                  VectorSimilarityFunction.EUCLIDEAN.compare(
                      TARGET, vectors.vectorValue(ords.index()))));
        }
      }
    }
    return hits;
  }

  @Test
  public void poll_deepTinySlices_matchesExhaustiveFilteredScores() throws Exception {
    var filter =
        new BooleanQuery.Builder()
            .add(priceRange(), Occur.FILTER)
            .add(new TermQuery(new Term("group", "0")), Occur.MUST_NOT)
            .build();
    var expected = exhaustive(filter);
    var config = openEndedOptions("{initialScoreBudget:1,lookaheadHits:2,refillEvery:1}");
    int references = this.reader.getRefCount();

    try (var cursor = RankedVectorCursor.open(this.searcher, "v", TARGET, filter, config)) {
      assertThat(drain(cursor, 1, 1)).containsExactlyElementsIn(expected);
      assertThat(cursor.poll(1, 1).exhausted()).isTrue();
    }

    assertThat(expected).isNotEmpty();
    assertThat(this.reader.getRefCount()).isEqualTo(references);
  }

  @Test
  public void poll_smallStringInFilter_admitsAndMatchesIndependentTermUnion() throws Exception {
    var terms =
        List.of(new BytesRef("1"), new BytesRef("2"), new BytesRef("1"), new BytesRef("absent"));
    var filter =
        new IndexOrDocValuesQuery(
            new TermInSetQuery("group", terms),
            SortedSetDocValuesField.newSlowSetQuery("group", terms));
    // Includes matches from both vector-bearing leaves, a deleted match, missing vectors,
    // and repeated terms. Charge-aware admission must still serve an ordinary small IN.
    var union =
        new BooleanQuery.Builder()
            .add(new TermQuery(new Term("group", "1")), Occur.SHOULD)
            .add(new TermQuery(new Term("group", "2")), Occur.SHOULD)
            .build();
    var expected = exhaustive(union);
    try (var cursor =
        RankedVectorCursor.open(this.searcher, "v", TARGET, filter, openEndedOptions("true"))) {
      assertThat(expected).isNotEmpty();
      assertThat(drain(cursor, 2, 3)).containsExactlyElementsIn(expected);
    }
  }

  @Test
  public void poll_equivalentInFiltersAcrossTermCutoff_preserveIdsAndScores() throws Exception {
    var union =
        new BooleanQuery.Builder()
            .add(new TermQuery(new Term("group", "1")), Occur.SHOULD)
            .add(new TermQuery(new Term("group", "2")), Occur.SHOULD)
            .build();
    var expected = exhaustive(union);
    assertThat(expected).isNotEmpty();

    // Padding with absent terms changes the execution path without changing the answer.
    // The duplicate exercises the distinction between supplied terms and unique terms.
    for (int uniqueCount : List.of(15, 16, 17)) {
      var terms = new ArrayList<>(List.of(new BytesRef("2"), new BytesRef("1"), new BytesRef("2")));
      for (int i = 2; i < uniqueCount; i++) {
        terms.add(new BytesRef("absent-" + i));
      }
      var filter =
          new IndexOrDocValuesQuery(
              new TermInSetQuery("group", terms),
              SortedSetDocValuesField.newSlowSetQuery("group", terms));
      try (var cursor =
          RankedVectorCursor.open(this.searcher, "v", TARGET, filter, openEndedOptions("true"))) {
        assertWithMessage("%s distinct terms", uniqueCount)
            .that(drain(cursor, 1, 3))
            .containsExactlyElementsIn(expected);
        assertThat(cursor.poll(1, 1).exhausted()).isTrue();
      }
    }
  }

  @Test
  public void poll_wideInInsideBooleanFilter_matchesIndependentUnion() throws Exception {
    var terms = new ArrayList<BytesRef>();
    for (int i = 0; i < 80; i++) {
      terms.add(new BytesRef("0-absent-" + i));
    }
    terms.addAll(List.of(new BytesRef("1"), new BytesRef("2"), new BytesRef("z")));
    var wide =
        new IndexOrDocValuesQuery(
            new TermInSetQuery("group", terms),
            SortedSetDocValuesField.newSlowSetQuery("group", terms));
    var filter =
        new BooleanQuery.Builder()
            .add(priceRange(), Occur.FILTER)
            .add(wide, Occur.MUST_NOT)
            .build();
    var reference =
        new BooleanQuery.Builder()
            .add(priceRange(), Occur.FILTER)
            .add(new TermQuery(new Term("group", "1")), Occur.MUST_NOT)
            .add(new TermQuery(new Term("group", "2")), Occur.MUST_NOT)
            .build();
    var expected = exhaustive(reference);
    assertThat(expected).isNotEmpty();
    try (var cursor =
        RankedVectorCursor.open(this.searcher, "v", TARGET, filter, openEndedOptions("true"))) {
      assertThat(drain(cursor, 1, 3)).containsExactlyElementsIn(expected);
    }
  }

  @Test
  public void compile_wideInChecksDeadlineWhileSeekingAbsentTerms() {
    var leaf = this.reader.leaves().getFirst().reader();
    var local = new IndexSearcher(leaf);
    var checks = new java.util.concurrent.atomic.AtomicInteger();
    local.setTimeout(() -> checks.incrementAndGet() == 2);
    // Between indexed terms "0" and "1". No matching postings can trigger cancellation.
    var terms =
        java.util.stream.IntStream.range(0, 1000)
            .mapToObj(i -> new BytesRef("0-absent-" + i))
            .toList();
    try (var memory = new DeepStreamMemory()) {
      assertThrows(
          DeadlineExceededException.class,
          () ->
              CandidateFilter.compile(
                  local, leaf.getContext(), new TermInSetQuery("group", terms), memory));
      assertThat(memory.bytes()).isGreaterThan(0L);
    }
  }

  @Test
  public void open_cancelledDuringSmallLeadSelection_stopsProbingRequiredTerms() throws Exception {
    var probes = new java.util.concurrent.atomic.AtomicInteger();
    var clauses = new BooleanQuery.Builder();
    var doc = new Document();
    doc.add(new KnnFloatVectorField("v", TARGET));
    int clauseCount = 768;
    java.util.stream.IntStream.range(0, clauseCount)
        .forEach(
            i -> {
              String value = Integer.toString(i);
              doc.add(new StringField("group", value, Field.Store.NO));
              clauses.add(
                  new TermQuery(new Term("group", value)) {
                    @Override
                    public Term getTerm() {
                      probes.incrementAndGet();
                      return super.getTerm();
                    }
                  },
                  Occur.FILTER);
            });
    var options = openEndedOptions("{initialScoreBudget:1}");
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      // Every required term occurs twice, so none qualifies as a one-document scan lead.
      writer.addDocument(doc);
      writer.addDocument(doc);
      var filter = clauses.build();
      try (var snapshot = DirectoryReader.open(writer);
          var scope =
              QueryCancellation.openScope(
                  () -> {
                    if (probes.get() > 0) {
                      throw new CancellationException("Cancelled during term dictionary lookup");
                    }
                  })) {
        assertThrows(
            CancellationException.class,
            () ->
                RankedVectorCursor.open(
                        new IndexSearcher(snapshot),
                        "v",
                        TARGET,
                        filter,
                        options,
                        RankedVectorCursor.Use.CURSOR,
                        1)
                    .close());
      }
    }
    assertThat(probes.get()).isLessThan(clauseCount);
  }

  @Test
  public void compile_wideBooleanHonorsDeadlineWhileBuildingClauses() {
    var leaf = this.reader.leaves().getFirst();
    var local = new IndexSearcher(leaf.reader());
    var checks = new java.util.concurrent.atomic.AtomicInteger();
    local.setTimeout(() -> checks.incrementAndGet() >= 2);
    var filter = new BooleanQuery.Builder();
    for (int i = 0; i < 512; i++) {
      filter.add(MatchAllDocsQuery.INSTANCE, Occur.SHOULD);
    }
    var memory = new DeepStreamMemory();
    try (memory) {
      assertThrows(
          DeadlineExceededException.class,
          () -> CandidateFilter.compile(local, leaf, filter.build(), memory));
      assertThat(memory.bytes()).isGreaterThan(0L);
    }
    assertThat(memory.bytes()).isEqualTo(0L);
  }

  @Test
  public void poll_deepNoPassingVectors_exhaustsWithoutFalseHits() throws Exception {
    var filter =
        new BooleanQuery.Builder()
            .add(priceRange(), Occur.FILTER)
            .add(LongPoint.newRangeQuery("price", 175, 190), Occur.FILTER)
            .build();
    var config = openEndedOptions("{initialScoreBudget:1,lookaheadHits:1}");

    try (var cursor = RankedVectorCursor.open(this.searcher, "v", TARGET, filter, config)) {
      assertThat(drain(cursor, 1, 1)).containsExactlyElementsIn(exhaustive(filter));
      assertThat(cursor.poll(1, 1).exhausted()).isTrue();
    }
  }

  @Test
  public void poll_disconnectedLeaf_reseedsUntilItMatchesExhaustiveOracle() throws Exception {
    var filter = priceRange();
    var expected = exhaustive(filter);
    var config = openEndedOptions("{initialScoreBudget:1,lookaheadHits:2,refillEvery:1}");

    try (var cursor =
        RankedVectorCursor.open(
            this.searcher,
            "v",
            TARGET,
            filter,
            config,
            RankedVectorCursor.Use.CURSOR,
            1,
            RankedVectorCursorTest::isolateGraphNodes)) {
      var actual = drain(cursor, 1, 1);

      assertThat(actual).containsExactlyElementsIn(expected);
      var segments = cursor.explanation(true, false).getArray("segments");
      assertThat(segments.get(0).asDocument().getInt32("reseeds").getValue()).isGreaterThan(50);
    }
  }

  @Test
  public void open_deepWithManyLeaves_boundsDerivedStartupAndDrainsEveryLeaf() throws Exception {
    var config = openEndedOptions("true");
    var readers = new IndexReader[8];
    Arrays.fill(readers, this.reader);
    var expectedPerReader = exhaustive(MatchAllDocsQuery.INSTANCE);
    try (var reader = new MultiReader(readers, false);
        var cursor =
            RankedVectorCursor.open(
                new IndexSearcher(reader),
                "v",
                TARGET,
                null,
                config,
                RankedVectorCursor.Use.CURSOR,
                10_000)) {
      var expected = new ArrayList<RankedVectorCursor.Hit>();
      for (int i = 0; i < readers.length; i++) {
        int base = i * this.reader.maxDoc();
        expectedPerReader.forEach(
            h -> expected.add(new RankedVectorCursor.Hit(base + h.doc(), h.score())));
      }

      assertThat(cursor.explanation(false, false).getInt32("initialScoreBudget").getValue())
          .isEqualTo(65_536);
      assertThat(drain(cursor, 127, 256)).containsExactlyElementsIn(expected);
    }
  }

  @Test
  public void open_cancelledOnPilotWorker_releasesReader() throws Exception {
    var config = openEndedOptions("true");
    var caller = Thread.currentThread();
    int refs = this.reader.getRefCount();
    try (var worker = Executors.newSingleThreadExecutor();
        var cancellation =
            QueryCancellation.openScope(
                () -> {
                  if (Thread.currentThread() != caller) {
                    throw new CancellationException("pilot cancelled");
                  }
                })) {
      // Run the submitted leaf tasks on the worker before Lucene can claim them on the caller.
      var searcher =
          new IndexSearcher(this.reader, task -> CompletableFuture.runAsync(task, worker).join());

      assertThrows(
          CancellationException.class,
          () -> {
            try (var cursor = RankedVectorCursor.open(searcher, "v", TARGET, null, config)) {
              cursor.poll(1, 1);
            }
          });
    }
    assertThat(this.reader.getRefCount()).isEqualTo(refs);
  }

  @Test
  public void open_interruptedWithPilotStillRunning_holdsReaderUntilWorkerExits() throws Exception {
    var config = openEndedOptions("{initialScoreBudget:1}");
    int refs = this.reader.getRefCount();
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var callerJoined = new CountDownLatch(1);
    var callingThread = new AtomicReference<Thread>();
    try (var worker = Executors.newSingleThreadExecutor();
        var caller = Executors.newSingleThreadExecutor()) {
      var searcher =
          new IndexSearcher(
              this.reader,
              task -> {
                worker.execute(task);
                awaitPilotLatch(entered);
              });
      var opening =
          caller.submit(
              () -> {
                callingThread.set(Thread.currentThread());
                try (var cursor =
                    RankedVectorCursor.open(
                        searcher,
                        "v",
                        TARGET,
                        null,
                        config,
                        RankedVectorCursor.Use.CURSOR,
                        1,
                        vectors -> {
                          if (Thread.currentThread() == callingThread.get()) {
                            callerJoined.countDown();
                            Thread.currentThread().interrupt();
                          } else {
                            entered.countDown();
                            awaitPilotLatch(release);
                          }
                          return vectors;
                        })) {
                  return cursor.cachedNodes();
                }
              });
      try {
        awaitPilotLatch(callerJoined);
        try {
          opening.get(300, TimeUnit.MILLISECONDS);
        } catch (TimeoutException | java.util.concurrent.ExecutionException ignored) {
          // Inspect the reader before the held worker is allowed to leave Lucene.
        }
        assertWithMessage("worker still owns the pinned reader")
            .that(this.reader.getRefCount())
            .isEqualTo(refs + 1);
        assertThat(opening.isDone()).isFalse();
      } finally {
        release.countDown();
      }
      assertThrows(
          java.util.concurrent.ExecutionException.class, () -> opening.get(5, TimeUnit.SECONDS));
    }
    assertThat(this.reader.getRefCount()).isEqualTo(refs);
  }

  private static void awaitPilotLatch(CountDownLatch latch) {
    try {
      assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException interrupted) {
      throw new AssertionError(interrupted);
    }
  }

  @Test
  public void test_wideBooleanDeadlineDuringFirstClause_stopsMembershipEvaluation()
      throws Exception {
    var leaf = this.reader.leaves().getFirst();
    var local = new IndexSearcher(leaf.reader());
    var expired = new AtomicBoolean();
    var expireOnFirstClause = new AtomicBoolean();
    local.setTimeout(expired::get);
    var clauses = new BooleanQuery.Builder();
    clauses.add(
        new TermQuery(new Term("group", "0")) {
          @Override
          public Weight createWeight(IndexSearcher searcher, ScoreMode mode, float boost)
              throws IOException {
            return new FilterWeight(super.createWeight(searcher, mode, boost)) {
              @Override
              public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                expired.set(expireOnFirstClause.get());
                return super.scorerSupplier(context);
              }
            };
          }
        },
        Occur.SHOULD);
    for (int i = 1; i < 512; i++) {
      clauses.add(new TermQuery(new Term("group", Integer.toString(i))), Occur.SHOULD);
    }
    try (var memory = new DeepStreamMemory()) {
      var membership =
          CandidateFilter.compile(local, leaf.reader().getContext(), clauses.build(), memory);
      var docs = new int[] {0, 1, 2};
      var matches = new boolean[docs.length];
      membership.test(docs, matches);
      assertThat(matches).isEqualTo(new boolean[] {true, true, true});
      expireOnFirstClause.set(true);
      assertThrows(DeadlineExceededException.class, () -> membership.test(docs, matches));
    }
  }

  @Test
  public void open_sparseGraphlessLeaf_reservesForVectorsAndSkipsMissingDocuments()
      throws Exception {
    var config = openEndedOptions("{initialScoreBudget:1,lookaheadHits:1}");
    try (var dir = new ByteBuffersDirectory()) {
      try (var writer =
          new IndexWriter(
              dir, new IndexWriterConfig().setCodec(codecWithGraphThreshold(Integer.MAX_VALUE)))) {
        writer.addDocument(new Document());
        var vector = new Document();
        vector.add(new KnnFloatVectorField("v", TARGET));
        writer.addDocument(vector);
        for (int i = 0; i < 10_000; i++) {
          writer.addDocument(new Document());
        }
        writer.addDocument(vector);
        writer.forceMerge(1);
      }
      try (var reader = DirectoryReader.open(dir);
          var cursor =
              RankedVectorCursor.open(new IndexSearcher(reader), "v", TARGET, null, config)) {
        assertThat(drain(cursor, 1, 1))
            .containsExactly(
                new RankedVectorCursor.Hit(1, 1f), new RankedVectorCursor.Hit(10002, 1f));
        var stats = cursor.explanation(true, false);
        assertThat(stats.getInt64("reservedMemoryBytes").getValue()).isLessThan(1L << 20);
        assertThat(stats.getInt32("totalDistinctScored").getValue()).isEqualTo(2);
      }
    }
  }

  @Test
  public void explanation_memoryOnlyCursor_reportsEffectiveQueueCapacity() throws Exception {
    var config = openEndedOptions("{initialScoreBudget:120,lookaheadHits:1}");
    String pathKey = "mongot.vectorStream.scratchPath";
    String capacityKey = "mongot.vectorStream.queueEntries";
    String previousPath = System.clearProperty(pathKey);
    String previousCapacity = System.setProperty(capacityKey, "16");
    try (var cursor = RankedVectorCursor.open(this.searcher, "v", TARGET, null, config)) {
      var stats = cursor.explanation(true, false);
      // No page has been delivered. At most one accepted hit left its leaf for the lookahead.
      int minimumResident =
          stats.getArray("segments").stream()
              .mapToInt(segment -> segment.asDocument().getInt32("filterAccepted").getValue() - 1)
              .max()
              .orElseThrow();
      assertThat(stats.getInt64("peakScratchBytes").getValue()).isEqualTo(0);
      assertThat(minimumResident).isGreaterThan(16);
      var reportedLimit = stats.getInt32("hotQueueEntriesPerLeaf", null);
      assertWithMessage("reported queue capacity must cover %s resident hits", minimumResident)
          .that(reportedLimit == null || reportedLimit.getValue() >= minimumResident)
          .isTrue();
    } finally {
      restoreProperty(pathKey, previousPath);
      restoreProperty(capacityKey, previousCapacity);
    }
  }

  @Test
  public void poll_spilledCursor_matchesMemoryOrderAndReleasesRuns() throws Exception {
    var config = openEndedOptions("{initialScoreBudget:120,lookaheadHits:3,refillEvery:3}");
    var root = this.temp.getRoot().toPath().resolve("scratch");
    String pathKey = "mongot.vectorStream.scratchPath";
    String capacityKey = "mongot.vectorStream.queueEntries";
    String previousPath = System.setProperty(pathKey, root.toString());
    String previousCapacity = System.setProperty(capacityKey, "8192");
    try (var reference = RankedVectorCursor.open(this.searcher, "v", TARGET, null, config)) {
      var expected = drain(reference, 3, 7);
      System.setProperty(capacityKey, "16");

      try (var spilled = RankedVectorCursor.open(this.searcher, "v", TARGET, null, config);
          var abandoned = RankedVectorCursor.open(this.searcher, "v", TARGET, null, config)) {
        assertThat(abandoned.poll(1, 8).hits()).hasSize(1);
        try (var dirs = Files.list(root)) {
          assertThat(dirs.filter(Files::isDirectory).count()).isEqualTo(2);
        }
        try (var scope =
            QueryCancellation.openScope(
                () -> {
                  throw new CancellationException();
                })) {
          assertThrows(CancellationException.class, () -> abandoned.poll(1, 8));
        }
        try (var dirs = Files.list(root)) {
          assertThat(dirs.filter(Files::isDirectory).count()).isEqualTo(1);
        }
        assertThat(drain(spilled, 3, 7)).containsExactlyElementsIn(expected).inOrder();
        assertThat(spilled.explanation(true, false).getInt64("peakScratchBytes").getValue())
            .isGreaterThan(4096L);
      }
      try (var files = Files.list(root)) {
        assertThat(files.map(path -> path.getFileName().toString()).toList())
            .containsExactly("owner.lock");
      }
    } finally {
      restoreProperty(pathKey, previousPath);
      restoreProperty(capacityKey, previousCapacity);
    }
  }

  @Test
  public void open_processMemoryQuota_reusesReservationAfterEarlyClose() throws Exception {
    var config = openEndedOptions("{initialScoreBudget:65536}");
    int refs = this.reader.getRefCount();
    var live = new ArrayList<RankedVectorCursor>();
    try {
      // Each cursor reserves over 16 MiB against a 256 MiB process budget.
      var failure =
          assertThrows(
              VectorStreamResourceLimitException.class,
              () -> {
                for (int i = 0; i < 16; i++) {
                  live.add(RankedVectorCursor.open(this.searcher, "v", TARGET, null, config));
                }
              });
      assertThat(failure).hasMessageThat().contains("memory quota");
      assertThat(live).isNotEmpty();
      assertThat(this.reader.getRefCount()).isEqualTo(refs + live.size());
      live.removeFirst().close();
      try (var replacement = RankedVectorCursor.open(this.searcher, "v", TARGET, null, config)) {
        assertThat(drain(replacement, 8, 16))
            .containsExactlyElementsIn(exhaustive(MatchAllDocsQuery.INSTANCE));
      }
    } finally {
      org.apache.lucene.util.IOUtils.close(live);
    }
    assertThat(this.reader.getRefCount()).isEqualTo(refs);
  }

  private static void restoreProperty(String key, String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }

  private static StreamingVectors isolateGraphNodes(StreamingVectors vectors) {
    var isolated =
        new HnswGraph() {
          @Override
          public void seek(int level, int target) {}

          @Override
          public int nextNeighbor() {
            return DocIdSetIterator.NO_MORE_DOCS;
          }

          @Override
          public int size() {
            return vectors.graph().size();
          }

          @Override
          public int numLevels() {
            return 1;
          }

          @Override
          public int maxConn() {
            return 0;
          }

          @Override
          public int entryNode() {
            return 0;
          }

          @Override
          public NodesIterator getNodesOnLevel(int level) {
            return new ArrayNodesIterator(java.util.stream.IntStream.range(0, size()).toArray());
          }

          @Override
          public int neighborCount() {
            return 0;
          }
        };
    return new StreamingVectors(
        vectors.format(),
        vectors.scoring(),
        isolated,
        vectors.values(),
        vectors.traversal(),
        vectors.output());
  }

  @Test
  public void poll_sparseFilteredSegments_drainsOnceWithStablePagingAndExactScores()
      throws Exception {
    var filter =
        new BooleanQuery.Builder()
            .add(priceRange(), Occur.FILTER)
            .add(new TermQuery(new Term("group", "1")), Occur.SHOULD)
            .add(new TermQuery(new Term("group", "2")), Occur.SHOULD)
            .setMinimumNumberShouldMatch(1)
            .build();
    var expected =
        java.util.stream.IntStream.rangeClosed(75, 125)
            .filter(id -> id % 3 != 0 && id % 7 != 0 && id != 100)
            .mapToObj(
                id ->
                    new RankedVectorCursor.Hit(
                        id,
                        VectorSimilarityFunction.EUCLIDEAN.compare(TARGET, new float[] {id, 0})))
            .toList();
    int refs = this.reader.getRefCount();

    try (var first = RankedVectorCursor.open(this.searcher, "v", TARGET, filter, BUDGET);
        var second = RankedVectorCursor.open(this.searcher, "v", TARGET, filter, BUDGET)) {
      var tiny = drain(first, 1, 1);
      var large = drain(second, 17, 56);

      assertThat(tiny).containsExactlyElementsIn(expected);
      assertThat(large).containsExactlyElementsIn(tiny).inOrder();
      assertThat(first.poll(2, 1).exhausted()).isTrue();
    }
    assertThat(this.reader.getRefCount()).isEqualTo(refs);
  }

  @Test
  public void poll_fullyExpandedWarmup_deliversAllHitsWithoutRefillWork() throws IOException {
    var limits = new StreamingOptions(300, 1000, 1, 1, 500);
    int liveVectors = 200 - 29 - 1; // multiples of seven have no vector, document 100 is deleted
    try (var cursor = RankedVectorCursor.open(this.searcher, "v", TARGET, null, limits)) {
      var batch = cursor.poll(liveVectors, liveVectors);

      assertThat(batch.hits()).hasSize(liveVectors);
      assertThat(batch.exhausted()).isTrue();
    }
  }

  @Test
  public void refineCandidates_competitiveFrontier_improvesProvisionalHits() throws Exception {
    var options = new StreamingOptions(1, 1, 1000, 8, 500);
    int candidates = 8;
    try (var cursor =
        RankedVectorCursor.open(
            this.searcher,
            "v",
            TARGET,
            null,
            options,
            RankedVectorCursor.Use.FINITE_STAGE,
            candidates)) {
      var provisional = cursor.poll(candidates, 100).hits();
      var refined = new ArrayList<>(provisional);
      cursor.refineCandidates(refined);

      assertThat(refined).hasSize(candidates);
      assertThat(refined.stream().map(RankedVectorCursor.Hit::doc).distinct().count())
          .isEqualTo(candidates);
      assertThat(refined.stream().mapToDouble(RankedVectorCursor.Hit::score).sum())
          .isGreaterThan(provisional.stream().mapToDouble(RankedVectorCursor.Hit::score).sum());
    }
  }

  @Test
  public void refineCandidates_atCacheCap_keepsBestKnownHits() throws Exception {
    var options = new StreamingOptions(1, 1, 1000, 8, 2);
    try (var cursor =
        RankedVectorCursor.open(
            this.searcher, "v", TARGET, null, options, RankedVectorCursor.Use.FINITE_STAGE, 2)) {
      var provisional = cursor.poll(2, 2).hits();
      var refined = new ArrayList<>(provisional);
      cursor.refineCandidates(refined);

      assertThat(cursor.cachedNodes()).isEqualTo(2);
      assertThat(refined).containsExactlyElementsIn(provisional);
    }
  }

  @Test
  public void refineCandidates_oneCacheSlotLeft_stopsWithinFinalNeighborhood() throws Exception {
    var options = new StreamingOptions(1, 1, 1000, 8, 3);
    try (var cursor =
        RankedVectorCursor.open(
            this.searcher, "v", TARGET, null, options, RankedVectorCursor.Use.FINITE_STAGE, 2)) {
      var hits = new ArrayList<>(cursor.poll(2, 2).hits());
      cursor.refineCandidates(hits);

      assertThat(hits).hasSize(2);
      assertThat(cursor.cachedNodes()).isEqualTo(3);
    }
  }

  @Test
  public void completedNodes_finalScoringBatchTruncated_keepsLastNeighborhoodForRefill()
      throws IOException {
    var vectors =
        StreamingVectors.open(
            this.reader.leaves().getFirst(),
            "v",
            (factory, similarity, values) ->
                factory.getRandomVectorScorer(similarity, values, TARGET),
            VectorEncoding.FLOAT32,
            false);
    var graph = new WarmupGraph(vectors.graph());
    readNeighborhood(graph, 0);
    readNeighborhood(graph, 1);

    assertThat(graph.completedNodes(true)).containsExactly(0);
  }

  private static void readNeighborhood(WarmupGraph graph, int ord) throws IOException {
    graph.seek(0, ord);
    while (graph.nextNeighbor() != DocIdSetIterator.NO_MORE_DOCS) {
      // Lucene can drain this iterator before limiting how many neighbors it scores.
    }
  }

  @Test
  public void poll_visitLimitDuringWarmup_preservesReachableNeighbors() throws IOException {
    var expected =
        java.util.stream.IntStream.range(0, 200)
            .filter(id -> id % 7 != 0 && id != 100)
            .boxed()
            .toList();
    var limits = new StreamingOptions(8, 20, 2, 1, 500);
    try (var cursor = RankedVectorCursor.open(this.searcher, "v", TARGET, null, limits)) {
      // A graphless leaf scores every ordinal on open and cannot exercise this handoff.
      assertThat(cursor.cachedNodes()).isLessThan(expected.size());
      var docs = drain(cursor, 5, 2).stream().map(RankedVectorCursor.Hit::doc).toList();

      assertThat(docs).containsExactlyElementsIn(expected);
    }
  }

  @Test
  public void poll_negatedMultivaluedPointRange_agreesWithOrdinaryLucene() throws Exception {
    var filter =
        new BooleanQuery.Builder()
            .add(priceRange(), Occur.FILTER)
            .add(LongPoint.newRangeQuery("offers", 181, 226), Occur.MUST_NOT)
            .build();
    var reference =
        new BooleanQuery.Builder()
            .add(filter, Occur.FILTER)
            .add(new org.apache.lucene.search.FieldExistsQuery("v"), Occur.FILTER)
            .build();
    var expected =
        Arrays.stream(this.searcher.search(reference, 200).scoreDocs).map(hit -> hit.doc).toList();

    try (var cursor = RankedVectorCursor.open(this.searcher, "v", TARGET, filter, BUDGET)) {
      var docs = drain(cursor, 3, 1).stream().map(RankedVectorCursor.Hit::doc).toList();

      assertThat(expected).isNotEmpty();
      assertThat(docs).containsExactlyElementsIn(expected);
    }
  }

  @Test
  public void open_selectiveConjunctionWithOneNodeBudget_usesUniqueTermInEitherOrder()
      throws Exception {
    var config = openEndedOptions("{initialScoreBudget:1,maxCachedNodes:1,lookaheadHits:1}");
    var group = new TermQuery(new Term("group", "0"));
    var id = new TermQuery(new Term("id", "102"));
    var uniqueFirst =
        new BooleanQuery.Builder().add(id, Occur.FILTER).add(group, Occur.FILTER).build();
    var groupFirst =
        new BooleanQuery.Builder().add(group, Occur.FILTER).add(id, Occur.FILTER).build();
    var expected = exhaustive(uniqueFirst);
    assertThat(expected).hasSize(1);
    assertThat(exhaustive(groupFirst)).isEqualTo(expected);

    try (var control = RankedVectorCursor.open(this.searcher, "v", TARGET, uniqueFirst, config)) {
      assertThat(drain(control, 1, 1)).isEqualTo(expected);
      assertThat(control.cachedNodes()).isEqualTo(1);
    }

    try (var reordered = RankedVectorCursor.open(this.searcher, "v", TARGET, groupFirst, config)) {
      assertThat(drain(reordered, 1, 1)).isEqualTo(expected);
      assertThat(reordered.cachedNodes()).isEqualTo(1);
    }
  }

  @Test
  public void open_rareRequiredTerm_scoresOnlyBoundedLead() throws Exception {
    var filter =
        new BooleanQuery.Builder()
            .add(priceRange(), Occur.FILTER)
            .add(new TermQuery(new Term("id", "101")), Occur.MUST)
            .build();
    try (var cursor =
        RankedVectorCursor.open(
            this.searcher, "v", TARGET, filter, new StreamingOptions(1, 1, 1, 1, 1))) {
      var batch = cursor.poll(3, 3);

      assertThat(batch.hits()).containsExactly(new RankedVectorCursor.Hit(101, 0.2f));
      assertThat(cursor.cachedNodes()).isEqualTo(1);
      assertThat(batch.exhausted()).isTrue();
    }
  }

  @Test
  public void open_memoryCapAndUnsupportedFilter_releaseReader() {
    int refs = this.reader.getRefCount();
    var cap = new StreamingOptions(3, 30, 1, 1, 1);

    assertThrows(
        IllegalArgumentException.class,
        () -> RankedVectorCursor.open(this.searcher, "v", TARGET, null, cap));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RankedVectorCursor.open(
                this.searcher,
                "v",
                TARGET,
                new org.apache.lucene.search.PrefixQuery(new Term("group", "1")),
                BUDGET));
    assertThat(this.reader.getRefCount()).isEqualTo(refs);
  }

  @Test
  public void poll_expiredDeadline_closesAndReleasesReader() throws Exception {
    int refs = this.reader.getRefCount();
    var expired = new java.util.concurrent.atomic.AtomicBoolean();
    this.searcher.setTimeout(expired::get);
    try (var cursor = RankedVectorCursor.open(this.searcher, "v", TARGET, null, BUDGET)) {
      expired.set(true);

      assertThrows(DeadlineExceededException.class, () -> cursor.poll(1, 1));
      assertThrows(IllegalStateException.class, () -> cursor.poll(1, 1));
    }
    assertThat(this.reader.getRefCount()).isEqualTo(refs);
  }

  private static final String QUERY_FIELDS =
      "{path:'v',limit:2,numCandidates:10,queryVector:[1.0,0.0]";

  private static StreamingOptions openEndedOptions(String stream) throws Exception {
    return ((ApproximateVectorSearchCriteria)
            VectorSearchQuery.fromBson(
                    BsonDocument.parse(
                        "{index:'idx',path:'v',queryVector:[1.0,0.0],stream:" + stream + "}"))
                .criteria())
        .streaming()
        .orElseThrow();
  }

  private static StreamingOptions options(String stream) throws Exception {
    var query =
        VectorSearchQuery.fromBson(
            BsonDocument.parse(QUERY_FIELDS + ",index:'idx',stream:" + stream + "}"));
    return ((ApproximateVectorSearchCriteria) query.criteria()).streaming().orElseThrow();
  }

  @Test
  public void parse_streamForms_shareDefaultsAcrossBothStages() throws Exception {
    var opts = options("true");
    assertThat(options("{}")).isEqualTo(opts);
    assertThat(opts.streamBson().asBoolean().getValue()).isTrue();
    try (var p =
        BsonDocumentParser.fromRoot(
                BsonDocument.parse(
                    QUERY_FIELDS + ",stream:{initialScoreBudget:8,lookaheadHits:3}}"))
            .build()) {
      var operator = VectorSearchOperator.fromBson(p);
      assertThat(((ApproximateVectorSearchCriteria) operator.criteria()).streaming().orElseThrow())
          .isEqualTo(options("{initialScoreBudget:8,lookaheadHits:3}"));
      assertThat(operator.operatorToBson().asDocument().getDocument("stream"))
          .isEqualTo(BsonDocument.parse("{initialScoreBudget:8,lookaheadHits:3}"));
    }
    assertThat(
            ((ApproximateVectorSearchCriteria)
                    VectorSearchQuery.fromBson(
                            BsonDocument.parse(QUERY_FIELDS + ",index:'idx',stream:false}"))
                        .criteria())
                .streaming())
        .isEmpty();
    assertThrows(BsonParseException.class, () -> options("42"));
    assertThrows(BsonParseException.class, () -> options("{unexpected:1}"));
    assertThrows(BsonParseException.class, () -> options("{initialScoreBudget:0}"));
    assertThrows(BsonParseException.class, () -> options("{lookaheadHits:11,maxCachedNodes:10}"));
    assertThrows(
        BsonParseException.class,
        () ->
            VectorSearchQuery.fromBson(
                BsonDocument.parse(QUERY_FIELDS + ",index:'idx',stream:true,streaming:{}}")));
    assertThrows(
        BsonParseException.class,
        () ->
            VectorSearchQuery.fromBson(
                BsonDocument.parse(
                    "{index:'idx',path:'v',limit:2,queryVector:[1.0],exact:true,stream:true}")));
  }

  @Test
  public void choose_thousandMatchingVectors_usesClassicWithoutSampling() throws IOException {
    var doc = new Document();
    doc.add(new KnnFloatVectorField("v", new float[] {1f}));
    doc.add(new StringField("group", "yes", Field.Store.NO));
    try (var directory = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(
                directory,
                new IndexWriterConfig().setCodec(codecWithGraphThreshold(Integer.MAX_VALUE)))) {
      writer.addDocuments(java.util.Collections.nCopies(1000, doc));
      try (var reader = DirectoryReader.open(writer)) {
        var decision =
            StreamRouting.choose(
                    reader,
                    "v",
                    VectorEncoding.FLOAT32,
                    new TermQuery(new Term("group", "yes")),
                    100,
                    10,
                    true,
                    false)
                .segments()
                .getFirst();
        assertThat(decision.stream()).isFalse();
        assertThat(decision.reason()).isEqualTo("smallVectorPopulation");
        assertThat(decision.vectors()).isEqualTo(1000);
        assertThat(decision.sampled()).isEqualTo(0);
      }
    }
  }

  @Test
  public void choose_sparseVectorField_samplesActualVectorDocs() throws Exception {
    var codec = codecWithGraphThreshold(Integer.MAX_VALUE);
    try (var directory = new ByteBuffersDirectory()) {
      try (var writer = new IndexWriter(directory, new IndexWriterConfig().setCodec(codec))) {
        var withVector = new Document();
        withVector.add(new KnnFloatVectorField("v", new float[] {1f}));
        withVector.add(new StringField("group", "yes", Field.Store.NO));
        for (int i = 0; i < 520000; i++) {
          withVector.removeFields("tag");
          if (i % 5 < 3) {
            withVector.add(new StringField("tag", "borderline", Field.Store.NO));
          }
          if (i % 5 < 4) {
            withVector.add(new StringField("tag", "broad", Field.Store.NO));
          }
          if (i % 8 == 0) {
            writer.addDocument(new Document());
          }
          writer.addDocument(withVector);
        }
        writer.forceMerge(1);
      }
      try (var base = DirectoryReader.open(directory);
          var reader = new MultiReader(new IndexReader[] {this.reader, base}, false)) {
        var yes = new TermQuery(new Term("group", "yes"));
        var plan =
            StreamRouting.choose(reader, "v", VectorEncoding.FLOAT32, yes, 100, 10, true, false);
        assertThat(plan.describe().getString("selected").getValue()).isEqualTo("mixed");
        var broad = plan.segments().getLast();
        assertThat(broad.vectors()).isEqualTo(520000);
        assertThat(broad.accepted()).isEqualTo(broad.sampled());
        assertThat(broad.stream()).isTrue();
        assertThat(plan.segments().getFirst().sampled()).isEqualTo(0);
        var range = new BooleanQuery.Builder().add(priceRange(), Occur.FILTER).build();
        var cheapRange =
            StreamRouting.choose(reader, "v", VectorEncoding.FLOAT32, range, 100, 10, true, false)
                .segments()
                .getLast();
        assertThat(cheapRange.reason()).isEqualTo("singleRange");
        assertThat(cheapRange.sampled()).isEqualTo(0);
        var fewer =
            StreamRouting.choose(
                    reader,
                    "v",
                    VectorEncoding.FLOAT32,
                    new TermQuery(new Term("tag", "broad")),
                    100,
                    10,
                    true,
                    false)
                .segments()
                .getLast();
        assertThat(fewer.reason()).isEqualTo("smallMatchingPopulation");
        assertThat(fewer.describe().getDouble("estimatedAcceptance").doubleValue()).isAtLeast(0.70);
        assertThat(fewer.describe().getInt64("estimatedMatchingVectors").longValue())
            .isEqualTo(520000L * fewer.accepted() / 512);
        var borderline =
            StreamRouting.choose(
                    reader,
                    "v",
                    VectorEncoding.FLOAT32,
                    new TermQuery(new Term("tag", "borderline")),
                    100,
                    10,
                    true,
                    false)
                .segments()
                .getLast();
        assertThat(borderline.reason()).isEqualTo("selectiveOrUncertain");
        assertThat(
                StreamRouting.choose(
                        reader, "v", VectorEncoding.FLOAT32, yes, 10000, 100, true, false)
                    .segments()
                    .getLast()
                    .reason())
            .isEqualTo("uncalibratedProfile");
      }
    }
  }

  @Test
  public void search_mixedLeafRoutes_preservesGlobalDocIdsAndLimit() throws Exception {
    var filter = new TermQuery(new Term("group", "1"));
    var stats = new BsonDocument();
    var segments =
        this.reader.leaves().stream()
            .map(
                ctx ->
                    new StreamRouting.Segment(
                        ctx,
                        "fixture",
                        ctx.ord == 1 ? "broadFilter" : "smallVectorPopulation",
                        ctx.reader().maxDoc(),
                        0,
                        0,
                        0,
                        ctx.ord == 1 ? stats : null))
            .toList();
    var plan = new StreamRouting(segments, 10, 100);
    var streaming =
        new StreamingKnnQuery.Floats("v", TARGET, 100, filter, StreamingOptions.defaults());
    var query =
        new MongotKnnFloatQuery(
            Mockito.mock(IndexMetricsUpdater.QueryingMetricsUpdater.class),
            FeatureFlags.getDefault(),
            "v",
            TARGET,
            100,
            filter,
            StreamingKnnQuery.routed(plan, streaming));
    var expected = this.searcher.search(new KnnFloatVectorQuery("v", TARGET, 100, filter), 10);
    var actual = this.searcher.search(query, 10);

    assertThat(stats.getBoolean("fallbackToClassic").getValue()).isFalse();
    assertThat(Arrays.stream(actual.scoreDocs).map(d -> d.doc).toList())
        .containsExactlyElementsIn(Arrays.stream(expected.scoreDocs).map(d -> d.doc).toList())
        .inOrder();
    long fromFirst = Arrays.stream(actual.scoreDocs).filter(d -> d.doc < 100).count();
    assertThat(fromFirst).isGreaterThan(0);
    assertThat(fromFirst).isLessThan(10);
  }

  @Test
  public void parse_openEndedAndAuto_preservesModeAndLimit() throws Exception {
    var fields = "{index:'idx',path:'v',queryVector:[1.0],numCandidates:4,stream:";
    var open =
        (ApproximateVectorSearchCriteria)
            VectorSearchQuery.fromBson(BsonDocument.parse(fields + "true}")).criteria();
    assertThat(open.isUnboundedStream()).isTrue();
    assertThat(open.resolveNumCandidates()).isEqualTo(4);
    assertThat(open.toBson().containsKey("limit")).isFalse();
    assertThat(open.toBson().getBoolean("stream").getValue()).isTrue();
    assertThat(open.streaming().orElseThrow().deep()).isTrue();
    assertThat(open.streaming().orElseThrow().maxCachedNodes()).isEqualTo(Integer.MAX_VALUE);
    assertThat(openEndedOptions("{}")).isEqualTo(open.streaming().orElseThrow());
    var auto =
        (ApproximateVectorSearchCriteria)
            VectorSearchQuery.fromBson(BsonDocument.parse(fields + "'auto',limit:2}")).criteria();
    assertThat(auto.toBson().getString("stream").getValue()).isEqualTo("auto");
    assertThat(auto.limit()).isEqualTo(2);
    assertThat(auto.streaming().orElseThrow().deep()).isFalse();
    assertThat(auto.streaming().orElseThrow().maxCachedNodes()).isEqualTo(250_000);
    assertThrows(
        BsonParseException.class,
        () -> VectorSearchQuery.fromBson(BsonDocument.parse(fields + "'auto'}")));
    assertThrows(
        BsonParseException.class,
        () -> VectorSearchQuery.fromBson(BsonDocument.parse(fields + "'automatic',limit:2}")));
  }

  @Test
  public void parse_openEndedStream_preservesExplicitDefaultCapAcrossStageRoundTrips()
      throws Exception {
    var body = BsonDocument.parse("{path:'v',queryVector:[1.0],stream:{maxCachedNodes:250000}}");
    VectorSearchOperator operator;
    try (var parser = BsonDocumentParser.fromRoot(body).build()) {
      operator = VectorSearchOperator.fromBson(parser);
    }
    var query =
        VectorSearchQuery.fromBson(body.clone().append("index", new org.bson.BsonString("idx")));

    assertThat(VectorSearchQuery.fromBson(query.toBson())).isEqualTo(query);
    var options = ((ApproximateVectorSearchCriteria) query.criteria()).streaming().orElseThrow();
    assertThat(options.deep()).isTrue();
    assertThat(options.maxCachedNodes()).isEqualTo(250_000);
    assertThat(operator.criteria()).isEqualTo(query.criteria());
    try (var parser = BsonDocumentParser.fromRoot(operator.operatorToBson().asDocument()).build()) {
      assertThat(VectorSearchOperator.fromBson(parser)).isEqualTo(operator);
    }
  }

  @Test
  public void parse_prototypeDeepField_rejectedAsUnknown() {
    assertThrows(BsonParseException.class, () -> openEndedOptions("{deep:true}"));
  }

  @Test
  public void poll_sharedWindowAndTinyBudget_deliversSameReachableSet() throws Exception {
    try (var c =
            RankedVectorCursor.open(
                this.searcher,
                "v",
                TARGET,
                priceRange(),
                options("{initialScoreBudget:1,lookaheadHits:4}"));
        var baseline = RankedVectorCursor.open(this.searcher, "v", TARGET, priceRange(), BUDGET)) {
      assertThat(c.cachedNodes()).isAtMost(1);
      assertThat(drain(c, 3, 1)).containsExactlyElementsIn(drain(baseline, 8, 5));
    }
  }

  @Test
  public void startPrefetch_withoutPolling_exploresWithinBudgetAndResumesAfterOneHit()
      throws Exception {
    var tasks = new ArrayDeque<Runnable>();
    var config = options("{initialScoreBudget:12,lookaheadHits:4,refillEvery:10000}");
    try (var c = RankedVectorCursor.open(this.searcher, "v", TARGET, null, config);
        var baseline = RankedVectorCursor.open(this.searcher, "v", TARGET, null, config)) {
      int initial = c.cachedNodes();
      c.startPrefetch(tasks::add);
      tasks.remove().run();

      assertThat(c.explanation(true, false).getInt32("prefetchRefills").getValue()).isEqualTo(1);
      assertThat(c.cachedNodes()).isGreaterThan(initial);
      assertThat(c.cachedNodes()).isAtMost(initial + 4);
      assertThat(tasks).isEmpty();

      var first = c.poll(1, 1);
      assertThat(first.hits()).hasSize(1);
      tasks.remove().run();
      assertThat(c.cachedNodes()).isAtMost(initial + 5);
      assertThat(tasks).isEmpty();

      var all = new ArrayList<>(first.hits());
      all.addAll(drain(c, 7, 3));
      assertThat(all).containsExactlyElementsIn(drain(baseline, 5, 2));
    }
    // A queued refill may outlive close. Running it must never touch the reader.
    tasks.forEach(Runnable::run);
  }

  @Test
  public void poll_workerBlocked_deliversReadyHitAndCloseWaitsForTraversal() throws Exception {
    int refs = this.reader.getRefCount();
    var worker = new AtomicReference<Thread>();
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    this.searcher.setTimeout(
        () -> {
          if (Thread.currentThread() == worker.get()) {
            entered.countDown();
            try {
              assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
              throw new AssertionError(e);
            }
          }
          return false;
        });
    var config = options("{initialScoreBudget:12,lookaheadHits:4}");
    try (var pool = Executors.newFixedThreadPool(2);
        var c = RankedVectorCursor.open(this.searcher, "v", TARGET, null, config)) {
      c.startPrefetch(
          task ->
              pool.execute(
                  () -> {
                    worker.set(Thread.currentThread());
                    task.run();
                  }));
      try {
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(c.poll(1, 1).hits()).hasSize(1);
        var closing =
            pool.submit(
                () -> {
                  c.close();
                  return true;
                });

        assertThrows(TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
        assertThat(this.reader.getRefCount()).isEqualTo(refs + 1);
        release.countDown();
        assertThat(closing.get(5, TimeUnit.SECONDS)).isTrue();
        assertThat(this.reader.getRefCount()).isEqualTo(refs);
      } finally {
        release.countDown();
      }
    }
  }

  @Test
  public void poll_prefetchRejected_drainsAllHitsOnCaller() throws Exception {
    var config = options("{initialScoreBudget:4,lookaheadHits:4}");
    try (var c = RankedVectorCursor.open(this.searcher, "v", TARGET, priceRange(), config);
        var baseline = RankedVectorCursor.open(this.searcher, "v", TARGET, priceRange(), config)) {
      c.startPrefetch(
          task -> {
            throw new RejectedExecutionException();
          });

      assertThat(drain(c, 3, 8)).containsExactlyElementsIn(drain(baseline, 3, 8)).inOrder();
      assertThat(c.explanation(true, false).getInt32("prefetchRefills").getValue()).isEqualTo(0);
    }
  }

  @Test
  public void poll_failedPrefetch_propagatesFailureAndReleasesReader() throws Exception {
    var fail = new AtomicBoolean();
    var failure = new IllegalStateException("failed vector read");
    this.searcher.setTimeout(
        () -> {
          if (fail.get()) {
            throw failure;
          }
          return false;
        });
    int refs = this.reader.getRefCount();
    var tasks = new ArrayDeque<Runnable>();
    try (var c =
        RankedVectorCursor.open(
            this.searcher, "v", TARGET, null, options("{initialScoreBudget:4,lookaheadHits:4}"))) {
      c.startPrefetch(tasks::add);
      fail.set(true);
      tasks.remove().run();
      fail.set(false);

      assertThat(assertThrows(IllegalStateException.class, () -> c.poll(1, 1)))
          .isSameInstanceAs(failure);
      assertThat(this.reader.getRefCount()).isEqualTo(refs);
    }
  }

  @Test
  public void poll_atCacheCap_deliversBufferedHitsBeforeNeedingAnotherDiscovery() throws Exception {
    try (var c =
        RankedVectorCursor.open(
            this.searcher,
            "v",
            TARGET,
            null,
            options("{initialScoreBudget:10,maxCachedNodes:10,lookaheadHits:2,refillEvery:1}"))) {
      assertThat(c.cachedNodes()).isEqualTo(10);
      var batch = c.poll(10, 24);
      int accepted =
          c.explanation(true, false).getArray("segments").stream()
              .mapToInt(s -> s.asDocument().getInt32("filterAccepted").getValue())
              .sum();
      assertThat(accepted).isGreaterThan(0);
      assertThat(batch.hits()).hasSize(accepted);
      assertThrows(IllegalArgumentException.class, () -> c.poll(1, 24));
      assertThat(c.cachedNodes()).isEqualTo(10);
    }
  }

  @Test
  public void rewrite_adaptiveCacheLimit_fallsBackAndReportsWhy() throws Exception {
    try (var ignored =
        Explain.setup(Optional.of(Explain.Verbosity.EXECUTION_STATS), Optional.empty())) {
      var actual =
          this.searcher.search(
              new StreamingKnnQuery.Floats(
                  "v", TARGET, 10, priceRange(), options("{maxCachedNodes:1}")),
              10);
      var expected =
          this.searcher.search(new KnnFloatVectorQuery("v", TARGET, 10, priceRange()), 10);
      assertThat(actual.scoreDocs).hasLength(expected.scoreDocs.length);
      for (int i = 0; i < actual.scoreDocs.length; i++) {
        assertThat(actual.scoreDocs[i].doc).isEqualTo(expected.scoreDocs[i].doc);
      }
      var builder = SearchExplainInformationBuilder.newBuilder();
      Explain.getQueryInfo()
          .orElseThrow()
          .getFeatureExplainer(VectorSearchExplainer.class)
          .orElseThrow()
          .emitExplanation(Explain.Verbosity.EXECUTION_STATS, builder);
      var stats = builder.build().toBson().getDocument("streamStats");
      assertThat(stats.getString("fallbackReason").getValue()).isEqualTo("cacheLimit");
      assertThat(stats.getInt32("totalDistinctScored").getValue()).isEqualTo(1);
    }
  }

  @Test
  public void rewrite_executionExplain_reportsEffectivePlanAndSegmentWork() throws Exception {
    try (var ignored =
        Explain.setup(Optional.of(Explain.Verbosity.EXECUTION_STATS), Optional.empty())) {
      this.searcher.search(
          new StreamingKnnQuery.Floats(
              "v", TARGET, 10, priceRange(), options("{initialScoreBudget:12,lookaheadHits:4}")),
          2);
      var feature =
          Explain.getQueryInfo()
              .orElseThrow()
              .getFeatureExplainer(VectorSearchExplainer.class)
              .orElseThrow();
      var builder = SearchExplainInformationBuilder.newBuilder();
      feature.emitExplanation(Explain.Verbosity.EXECUTION_STATS, builder);
      var report = builder.build().toBson().getDocument("streamStats");
      assertThat(report.getInt32("startupScored").getValue()).isAtMost(12);
      assertThat(report.getDouble("startupMillis").getValue()).isAtLeast(0.0);
      assertThat(report.getDouble("candidateCollectionMillis").getValue()).isAtLeast(0.0);
      assertThat(report.getInt32("lookaheadHits").getValue()).isEqualTo(4);
      assertThat(report.getArray("segments")).hasSize(2);
      assertThat(report.getArray("segments").get(0).asDocument().containsKey("format")).isTrue();
    }
  }

  @Test
  public void parse_streamingRoundTrip_preservesOptionsAndRejectsInvalidInput() throws Exception {
    String fields = "{index:'idx',path:'v',limit:2,queryVector:[1.0,0.0]";
    var baseline = VectorSearchQuery.fromBson(BsonDocument.parse(fields + "}"));
    var tuned =
        VectorSearchQuery.fromBson(
            BsonDocument.parse(fields + ",streaming:{refillEvery:3,rescoreAll:true}}"));

    assertThat(baseline.toBson().containsKey("streaming")).isFalse();
    assertThat(((ApproximateVectorSearchCriteria) tuned.criteria()).streaming().orElseThrow())
        .isEqualTo(new StreamingOptions(64, 1024, 3, 8, 250000, true));
    assertThat(VectorSearchQuery.fromBson(tuned.toBson())).isEqualTo(tuned);
    assertThrows(
        BsonParseException.class,
        () ->
            VectorSearchQuery.fromBson(BsonDocument.parse(fields + ",streaming:{rescoreAll:2}}")));
    assertThrows(
        BsonParseException.class,
        () -> VectorSearchQuery.fromBson(BsonDocument.parse(fields + ",streaming:{unknown:1}}")));
    assertThrows(
        BsonParseException.class,
        () ->
            VectorSearchQuery.fromBson(
                BsonDocument.parse(fields + ",streaming:{warmupVisits:0}}")));
    assertThrows(
        BsonParseException.class,
        () -> VectorSearchQuery.fromBson(BsonDocument.parse(fields + ",exact:true,streaming:{}}")));
  }
}
