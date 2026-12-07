package com.xgen.mongot.index.lucene.query;

import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.StoredSourceDefinition;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import java.util.Arrays;
import java.util.List;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.jetbrains.annotations.Nullable;

/**
 * Times the real leaf scorer with synthetic repeated inputs and a separately verified hit count.
 */
public final class ComputedFieldsBenchmark {
  private static final int DOCS = 8192;
  private static final SearchIndexDefinition INDEX =
      SearchIndexDefinitionBuilder.from(SearchIndexDefinitionBuilder.VALID_INDEX)
          .storedSource(StoredSourceDefinition.createIncludeAll())
          .build();

  private static int run(
      IndexSearcher searcher,
      ComputedFields fields,
      Query scope,
      boolean prune,
      boolean cache,
      @Nullable ComputedBinding.Stats stats)
      throws Exception {
    var binding = new ComputedBinding(fields, INDEX, prune, cache, stats);
    return searcher.count(
        new ComputedPredicate(
            binding,
            "unitsAfterAdjustment",
            scope,
            value -> value.isNumber() && value.asNumber().doubleValue() > 0));
  }

  public static void main(String[] args) throws Exception {
    System.out.println(
        "distinct stride costly prune cache hits reads evaluations cacheHits admissions skipped"
            + " medianMicros");
    for (int cardinality : List.of(8, 512, 8192)) {
      try (var dir = new ByteBuffersDirectory();
          var writer =
              new IndexWriter(
                  dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
        // A separate segment has no source values.
        for (int i = 0; i < 512; i++) {
          writer.addDocument(new Document());
        }
        writer.commit();
        for (int i = 0; i < DOCS; i++) {
          var doc = new Document();
          var source =
              new RawBsonDocument(
                  new BsonDocument("units", new BsonInt32(i % cardinality)),
                  new BsonDocumentCodec());
          doc.add(
              new StoredField(
                  FieldName.StaticField.STORED_SOURCE.getLuceneFieldName(),
                  source.getBackingArray(),
                  source.getByteOffset(),
                  source.getByteLength()));
          if (i % 31 == 0) {
            doc.add(new StringField("state", "selected", Field.Store.NO));
          }
          writer.addDocument(doc);
        }
        try (var reader = DirectoryReader.open(writer)) {
          var searcher = new IndexSearcher(reader);
          searcher.setQueryCache(null);
          for (int stride : List.of(1, 31)) {
            Query scope =
                stride == 1
                    ? new MatchAllDocsQuery()
                    : new TermQuery(new Term("state", "selected"));
            int expected = 0;
            for (int i = 0; i < DOCS; i += stride) {
              if (i % cardinality != 0) {
                expected++;
              }
            }
            for (boolean costly : List.of(false, true)) {
              String expr = "'$units'";
              if (costly) {
                for (int j = 0; j < 8; j++) {
                  expr = "{$multiply:[" + expr + ",1.01]}";
                }
              }
              var definitions = BsonDocument.parse("{unitsAfterAdjustment:" + expr + "}");
              for (boolean prune : List.of(false, true)) {
                for (boolean cache : List.of(false, true)) {
                  long[] samples = new long[5];
                  for (int sample = -2; sample < samples.length; sample++) {
                    var fields = ComputedFields.parse(definitions);
                    long start = System.nanoTime();
                    int actual = run(searcher, fields, scope, prune, cache, null);
                    long elapsed = System.nanoTime() - start;
                    if (actual != expected) {
                      throw new AssertionError("incorrect hit count " + actual);
                    }
                    if (sample >= 0) {
                      samples[sample] = elapsed;
                    }
                  }
                  Arrays.sort(samples);
                  var stats = new ComputedBinding.Stats();
                  int hits =
                      run(searcher, ComputedFields.parse(definitions), scope, prune, cache, stats);
                  System.out.printf(
                      "%d %d %b %b %b %d %d %d %d %d %d %d%n",
                      cardinality,
                      stride,
                      costly,
                      prune,
                      cache,
                      hits,
                      stats.reads.sum(),
                      stats.evaluations.sum(),
                      stats.hits.sum(),
                      stats.admissions.sum(),
                      stats.skipped.sum(),
                      samples[2] / 1000);
                }
              }
            }
          }
        }
      }
    }
  }
}
