package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;

import com.xgen.mongot.index.lucene.quantization.Mongot01042HnswBinaryQuantizedVectorsFormat;
import com.xgen.mongot.index.lucene.quantization.Mongot01042HnswBitVectorsFormat;
import com.xgen.mongot.index.lucene.vector.HnswWriteParams;
import com.xgen.mongot.index.lucene.vector.NativeHnswScalarQuantizedVectorsFormat;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.operators.ApproximateVectorSearchCriteria;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.VectorUtil;
import org.bson.BsonDocument;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

@RunWith(Parameterized.class)
public class StreamingQuantizationTest {
  enum Format {
    FLOAT32,
    INT8,
    BIT,
    SCALAR_FLOAT32,
    BINARY_FLOAT32,
    BINARY_INT8
  }

  @Parameterized.Parameters(name = "{0}/{1}")
  public static List<Object[]> formats() {
    var cases = new ArrayList<Object[]>();
    for (Format format : Format.values()) {
      for (var metric :
          List.of(
              VectorSimilarityFunction.EUCLIDEAN,
              VectorSimilarityFunction.COSINE,
              VectorSimilarityFunction.DOT_PRODUCT)) {
        if (format != Format.BIT || metric == VectorSimilarityFunction.EUCLIDEAN) {
          cases.add(new Object[] {format, metric});
        }
      }
    }
    return cases;
  }

  @Parameterized.Parameter public Format format;

  @Parameterized.Parameter(1)
  public VectorSimilarityFunction metric;

  private KnnVectorsFormat vectorsFormat() {
    var params = new HnswWriteParams(0, Lucene99HnswVectorsFormat.VERSION_START);
    return switch (this.format) {
      case FLOAT32, INT8 -> new Lucene99HnswVectorsFormat(16, 100, 0);
      case BIT -> new Mongot01042HnswBitVectorsFormat(16, 100, 1, Optional.empty(), params);
      case SCALAR_FLOAT32 ->
          new NativeHnswScalarQuantizedVectorsFormat(16, 100, 1, Optional.empty(), params);
      case BINARY_FLOAT32, BINARY_INT8 ->
          new Mongot01042HnswBinaryQuantizedVectorsFormat(16, 100, 1, Optional.empty(), params);
    };
  }

  private boolean usesBytes() {
    return this.format == Format.INT8
        || this.format == Format.BIT
        || this.format == Format.BINARY_INT8;
  }

  private static final int QUERY_ID = 54;

  private float expectedScore(byte[][] bytes, float[][] floats, int doc) {
    if (this.format == Format.BIT) {
      return 1f
          - (float) VectorUtil.xorBitCount(bytes[QUERY_ID], bytes[doc])
              / (Byte.SIZE * bytes[doc].length);
    }
    return usesBytes()
        ? this.metric.compare(bytes[QUERY_ID], bytes[doc])
        : this.metric.compare(floats[QUERY_ID], floats[doc]);
  }

  private Lucene104Codec codec() {
    var vectorFormat = vectorsFormat();
    return new Lucene104Codec() {
      @Override
      public KnnVectorsFormat getKnnVectorsFormatForField(String field) {
        return vectorFormat;
      }
    };
  }

  @ClassRule public static final TemporaryFolder scratch = new TemporaryFolder();

  @Test
  public void poll_forcedSpillAcrossSegments_matchesAllLiveFilteredIdsAndRetainedScores()
      throws Exception {
    int count = 384;
    byte[][] bytes = new byte[count][32];
    float[][] floats = new float[count][32];
    var random = new Random(47591);
    var eligible = new BitSet(count);
    var root = scratch.getRoot().toPath().resolve("runs");
    String oldRoot = System.setProperty("mongot.vectorStream.scratchPath", root.toString());
    String oldCapacity = System.setProperty("mongot.vectorStream.queueEntries", "16");
    try (var directory = new ByteBuffersDirectory()) {
      try (var writer =
          new IndexWriter(
              directory,
              new IndexWriterConfig().setCodec(codec()).setMergePolicy(NoMergePolicy.INSTANCE))) {
        for (int id = 0; id < count; id++) {
          random.nextBytes(bytes[id]);
          if (id % 7 == 0) {
            bytes[id] = bytes[0].clone();
          }
          for (int d = 0; d < floats[id].length; d++) {
            floats[id][d] = bytes[id][d] / 128f;
          }
          if (this.metric == VectorSimilarityFunction.DOT_PRODUCT) {
            VectorUtil.l2normalize(floats[id]);
          }
          var doc = new Document();
          doc.add(new StringField("id", Integer.toString(id), Field.Store.NO));
          if (id % 5 != 0) {
            doc.add(new StringField("group", "eligible", Field.Store.NO));
          }
          if (id % 13 != 0) {
            doc.add(
                usesBytes()
                    ? new KnnByteVectorField("v", bytes[id], this.metric)
                    : new KnnFloatVectorField("v", floats[id], this.metric));
          }
          eligible.set(id, id % 5 != 0 && id % 13 != 0 && id % 17 != 0);
          writer.addDocument(doc);
          if (id == count / 2 - 1) {
            writer.commit();
          }
        }
        for (int id = 0; id < count; id += 17) {
          writer.deleteDocuments(new Term("id", Integer.toString(id)));
        }
      }
      var options =
          ((ApproximateVectorSearchCriteria)
                  VectorSearchQuery.fromBson(
                          BsonDocument.parse(
                              "{path:'v',index:'idx',queryVector:[1],"
                                  + "stream:{initialScoreBudget:128,lookaheadHits:3}}"))
                      .criteria())
              .streaming()
              .orElseThrow();
      var filter = new TermQuery(new Term("group", "eligible"));
      var seen = new BitSet(count);
      try (var reader = DirectoryReader.open(directory);
          var cursor =
              usesBytes()
                  ? new StreamingKnnQuery.Bytes("v", bytes[QUERY_ID], 16, filter, options)
                      .openOnPinnedReader(new IndexSearcher(reader))
                  : new StreamingKnnQuery.Floats("v", floats[QUERY_ID], 16, filter, options)
                      .openOnPinnedReader(new IndexSearcher(reader))) {
        assertThat(reader.leaves()).hasSize(2);
        // The same eligible documents expressed as a string set exercise this codec's ordinal map.
        var ids = new ArrayList<BytesRef>();
        for (int id = 0; id < count; id++) {
          if (id % 5 != 0) {
            ids.add(new BytesRef(Integer.toString(id)));
          }
        }
        var in = new TermInSetQuery("id", ids);
        var encoding = usesBytes() ? VectorEncoding.BYTE : VectorEncoding.FLOAT32;
        var searcher = new IndexSearcher(reader);
        int expected = eligible.cardinality();
        for (int stop : List.of(1, expected, expected + 1)) {
          var hits = StreamingMatchCount.count(searcher, "v", encoding, in, stop);
          if (stop > expected) {
            assertThat(hits).isEqualTo(new TotalHits(expected, TotalHits.Relation.EQUAL_TO));
          } else {
            assertThat(hits.relation()).isEqualTo(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);
            assertThat(hits.value()).isAtLeast((long) stop);
            assertThat(hits.value()).isAtMost((long) expected);
          }
        }
        for (int i = 0; i < count * 4; i++) {
          int pageSize = 1 + random.nextInt(19);
          var page = cursor.poll(pageSize, 1 + random.nextInt(13));
          assertThat(page.hits().size()).isAtMost(pageSize);
          for (var hit : page.hits()) {
            int id = hit.doc();
            assertThat(eligible.get(id)).isTrue();
            assertThat(seen.get(id)).isFalse();
            seen.set(id);
            assertThat(hit.score()).isWithin(1e-6f).of(expectedScore(bytes, floats, id));
          }
          if (page.exhausted()) {
            break;
          }
        }
        assertThat(seen).isEqualTo(eligible);
        assertThat(cursor.poll(1, 1)).isEqualTo(new RankedVectorCursor.Batch(List.of(), true));
        assertThat(cursor.explanation(true, false).getInt64("peakScratchBytes").getValue())
            .isGreaterThan(4096);
      }
      try (var files = Files.list(root)) {
        assertThat(files.map(file -> file.getFileName().toString()).toList())
            .containsExactly("owner.lock");
      }
    } finally {
      restore("mongot.vectorStream.scratchPath", oldRoot);
      restore("mongot.vectorStream.queueEntries", oldCapacity);
    }
  }

  private static void restore(String key, String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }

  @Test
  public void stream_quantizedOrRawGraph_usesCorrectRetainedScoreAndStageCandidates()
      throws Exception {
    boolean bytes = usesBytes();
    var codec = codec();
    var random = new Random(917);
    byte[][] b = new byte[128][32];
    float[][] f = new float[128][32];
    try (var directory = new ByteBuffersDirectory()) {
      try (var writer = new IndexWriter(directory, new IndexWriterConfig().setCodec(codec))) {
        for (int i = 0; i < f.length; i++) {
          random.nextBytes(b[i]);
          for (int j = 0; j < f[i].length; j++) {
            f[i][j] = b[i][j] / 128f;
          }
          if (this.metric == VectorSimilarityFunction.DOT_PRODUCT) {
            VectorUtil.l2normalize(f[i]);
          }
          var doc = new Document();
          doc.add(
              bytes
                  ? new KnnByteVectorField("v", b[i], this.metric)
                  : new KnnFloatVectorField("v", f[i], this.metric));
          writer.addDocument(doc);
        }
      }
      var criteria =
          (ApproximateVectorSearchCriteria)
              VectorSearchQuery.fromBson(
                      BsonDocument.parse(
                          "{path:'v',index:'idx',limit:4,numCandidates:32,queryVector:[1.0],"
                              + "stream:{initialScoreBudget:96,lookaheadHits:8}}"))
                  .criteria();
      var options = criteria.streaming().orElseThrow();
      try (var reader = DirectoryReader.open(directory)) {
        var searcher = new IndexSearcher(reader);
        try (var c =
            bytes
                ? RankedVectorCursor.open(searcher, "v", b[QUERY_ID], null, options)
                : RankedVectorCursor.open(searcher, "v", f[QUERY_ID], null, options)) {
          assertThat(c.cachedNodes()).isAtMost(96);
          var segment = c.explanation(true, false).getArray("segments").get(0).asDocument();
          String policy =
              switch (this.format) {
                case BINARY_FLOAT32, BINARY_INT8, SCALAR_FLOAT32 -> "retainedOnAdmission";
                default -> "none";
              };
          assertThat(segment.getString("stageRescoring").getValue()).isEqualTo(policy);
          var batch = c.poll(4, 32);
          assertThat(batch.hits()).hasSize(4);
          for (var hit : batch.hits()) {
            assertThat(hit.score()).isWithin(1e-6f).of(expectedScore(b, f, hit.doc()));
          }
        }
        var query =
            bytes
                ? new StreamingKnnQuery.Bytes("v", b[QUERY_ID], 32, null, options)
                : new StreamingKnnQuery.Floats("v", f[QUERY_ID], 32, null, options);
        assertThat(searcher.search(query, 32).scoreDocs).hasLength(32);
      }
    }
  }
}
