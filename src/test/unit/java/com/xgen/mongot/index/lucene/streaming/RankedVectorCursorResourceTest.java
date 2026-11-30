package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.VectorStreamResourceLimitException;
import com.xgen.mongot.index.query.operators.ApproximateVectorSearchCriteria;
import com.xgen.mongot.index.query.operators.StreamingOptions;
import java.lang.ref.Reference;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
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
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonDocument;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class RankedVectorCursorResourceTest {
  private static final float[] TARGET = {1, 0};
  @Rule public final TemporaryFolder temp = new TemporaryFolder();

  private static StreamingOptions options(String stream) throws Exception {
    var query =
        VectorSearchQuery.fromBson(
            BsonDocument.parse("{index:'test',path:'v',queryVector:[1,0],stream:" + stream + "}"));
    return ((ApproximateVectorSearchCriteria) query.criteria()).streaming().orElseThrow();
  }

  private static void indexVectors(ByteBuffersDirectory directory, int count) throws Exception {
    try (var writer = new IndexWriter(directory, new IndexWriterConfig())) {
      for (int i = 0; i < count; i++) {
        var doc = new Document();
        doc.add(new KnnFloatVectorField("v", new float[] {i, 0}));
        doc.add(new StringField("brand", "label-0", Field.Store.NO));
        writer.addDocument(doc);
      }
      writer.forceMerge(1);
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
  public void open_oneDiscoveryAcrossManyLeaves_admitsAndReturnsOneHit() throws Exception {
    String key = "mongot.vectorStream.scratchPath";
    String previousPath =
        System.setProperty(key, this.temp.getRoot().toPath().resolve("scratch").toString());
    try (var dir = new ByteBuffersDirectory()) {
      indexVectors(dir, 8192);
      try (var leaf = DirectoryReader.open(dir)) {
        var children = new IndexReader[200];
        Arrays.fill(children, leaf);
        try (var reader = new MultiReader(children, false);
            var cursor =
                RankedVectorCursor.open(
                    new IndexSearcher(reader), "v", TARGET, null, options("{maxCachedNodes:1}"))) {
          assertThat(cursor.poll(1, 1).hits()).hasSize(1);
          assertThat(cursor.cachedNodes()).isEqualTo(1);
        }
      }
    } finally {
      restoreProperty(key, previousPath);
    }
  }

  private static void restoreProperty(String key, String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }

  @Test
  public void open_concurrentLargeInFilters_reservationsCoverRetainedHeap() throws Exception {
    // Separate heap, serial full GC, and a shared prebuilt query isolate retained cursor state
    // from unrelated tests and from transient BSON parsing / term construction.
    Path output = this.temp.newFile().toPath();
    var process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--enable-preview",
                "-Xmx512m",
                "-XX:+UseSerialGC",
                "-Dmongot.vectorStream.scratchPath="
                    + this.temp.getRoot().toPath().resolve("scratch"),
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

  public static final class FilterHeapProbe {
    @Test
    public void open_largeSharedPredicate_keepsAdmittedStateWithinReservations() throws Exception {
      try (var dir = new ByteBuffersDirectory()) {
        indexVectors(dir, 32);
        try (var leaf = DirectoryReader.open(dir);
            var reader = new MultiReader(new IndexReader[] {leaf, leaf}, false)) {
          checkHeap(new IndexSearcher(reader));
        }
      }
    }

    private static void checkHeap(IndexSearcher searcher) throws Exception {
      var terms = IntStream.range(0, 100_000).mapToObj(i -> new BytesRef("label-" + i)).toList();
      var filter =
          new IndexOrDocValuesQuery(
              new TermInSetQuery("brand", terms),
              SortedSetDocValuesField.newSlowSetQuery("brand", terms));
      var config = options("{initialScoreBudget:1,lookaheadHits:1}");
      try (var warm = RankedVectorCursor.open(searcher, "v", TARGET, null, config)) {
        assertThat(warm.poll(1, 4).hits()).hasSize(1);
      }
      var cursors = new ArrayList<RankedVectorCursor>();
      long before = usedHeapAfterCollection();
      @Var long reserved = 0;
      try {
        for (int i = 0; i < 6; i++) {
          try {
            var cursor = RankedVectorCursor.open(searcher, "v", TARGET, filter, config);
            cursors.add(cursor);
            reserved += cursor.explanation(false, false).getInt64("reservedMemoryBytes").getValue();
          } catch (VectorStreamResourceLimitException full) {
            break;
          }
        }
        long retained = usedHeapAfterCollection() - before;
        assertThat(reserved).isAtMost(256L << 20);
        // Allow class initialization / VM noise. The reproduced gap was hundreds of MiB.
        assertWithMessage(
                "live cursors=%s, reserved=%s, retained=%s", cursors.size(), reserved, retained)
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
