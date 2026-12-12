package com.xgen.mongot.index.lucene;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.mongot.index.query.QueryOptimizationFlags.DEFAULT_OPTIONS;

import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.ScoreDetails;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.ingestion.BsonDocumentProcessor;
import com.xgen.mongot.index.lucene.document.DefaultIndexingPolicy;
import com.xgen.mongot.index.lucene.document.LuceneIndexingPolicy;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.LuceneSearchQueryFactoryDistributor;
import com.xgen.mongot.index.lucene.searcher.FieldToSortableTypesMapping;
import com.xgen.mongot.index.lucene.util.LuceneDocumentIdEncoder;
import com.xgen.mongot.index.query.OperatorQuery;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.SearchQueryParseOptions;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.testing.mongot.index.analyzer.AnalyzerRegistryBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.lucene.synonym.SynonymRegistryBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.IntStream;
import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.MultiReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.junit.Test;

public class ComputedTokenScoreDetailsTest {
  private static final int ROWS = 128;
  private static final int COLUMNS = 8;
  private static final int LONG_LITERALS = 500;
  private static final String PADDING = "x".repeat(7996);

  @Test
  public void getScoreDetails_interleavedLeaves_resolvesEachTermOnceAndPreservesScores()
      throws Exception {
    assertReplay(IntStream.range(0, COLUMNS).mapToObj(i -> "label" + i).toList());
  }

  @Test
  public void getScoreDetails_collidingLongPaths_resolvesEachTermOnceAndPreservesScores()
      throws Exception {
    // Each Aa/BB pair contributes the same Java hash. Only the last six characters vary.
    var prefix = "x".repeat(4090);
    var paths =
        List.of("AaAaAa", "AaAaBB", "AaBBAa", "AaBBBB", "BBAaAa", "BBAaBB", "BBBBAa", "BBBBBB")
            .stream()
            .map(suffix -> prefix + suffix)
            .toList();
    assertThat(paths).hasSize(COLUMNS);
    assertThat(paths).containsNoDuplicates();
    assertThat(paths.stream().map(String::length).distinct()).containsExactly(4096);
    assertThat(paths.stream().map(String::hashCode).distinct().count()).isEqualTo(1);

    assertReplay(paths);
  }

  private static void assertReplay(List<String> paths) throws Exception {
    var index = indexDefinition(paths);
    var metrics = SearchIndex.mockMetricsFactory();
    var flags = FeatureFlags.withQueryFeaturesEnabled();
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            new IndexMetricsUpdater.QueryingMetricsUpdater(metrics),
            false,
            flags);
    try (var analyzer = new KeywordAnalyzer();
        var directory = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(
                directory,
                new IndexWriterConfig(analyzer).setMergePolicy(NoMergePolicy.INSTANCE))) {
      var policy =
          DefaultIndexingPolicy.create(
              analyzer,
              index.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
              new IndexMetricsUpdater.IndexingMetricsUpdater(metrics, IndexDefinition.Type.SEARCH),
              flags);
      writeSegment(writer, policy, paths, 0, "US");
      writeSegment(writer, policy, paths, 1, "CA");
      try (var reader = DirectoryReader.open(writer)) {
        assertThat(reader.leaves()).hasSize(2);
        var first = new CountingReader(reader.leaves().getFirst().reader());
        var second = new CountingReader(reader.leaves().getLast().reader());
        try (var wrapped = new MultiReader(new IndexReader[] {first, second}, false)) {
          checkReplay(factory, request(paths), wrapped, first, second);
        }
      }
    }
  }

  private static SearchIndexDefinition indexDefinition(List<String> paths) throws Exception {
    var fields = BsonDocument.parse("{rank:{type:'number'},area:{type:'token'}}");
    for (String path : paths) {
      fields.put(path, BsonDocument.parse("{type:'token'}"));
    }
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("mappings", new BsonDocument("fields", fields));
    return SearchIndexDefinition.fromBson(definition);
  }

  private static void writeSegment(
      IndexWriter writer, LuceneIndexingPolicy policy, List<String> paths, int segment, String area)
      throws Exception {
    for (int i = 0; i < ROWS; i++) {
      var rank = new BsonInt32(2 * i + segment);
      var row =
          new BsonDocument("_id", rank).append("rank", rank).append("area", new BsonString(area));
      var label =
          new BsonString(String.format(Locale.ROOT, "%04d", i) + (i < ROWS / 2 ? PADDING : ""));
      for (String path : paths) {
        row.put(path, label);
      }
      var block = policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(rank));
      BsonDocumentProcessor.process(BsonUtils.documentToRaw(row), block);
      writer.addDocuments(block.buildBlock());
    }
    writer.commit();
  }

  private static OperatorQuery request(List<String> paths) throws Exception {
    var alternatives = new BsonArray();
    // An in-range miss in each column, plus a reversed duplicate and long common-prefix misses.
    var miss = new BsonString("0032w");
    for (String path : paths) {
      var args = new BsonArray(List.of(new BsonString("$" + path), miss));
      alternatives.add(new BsonDocument("$eq", args));
    }
    var firstPath = new BsonString("$" + paths.getFirst());
    alternatives.add(new BsonDocument("$eq", new BsonArray(List.of(miss, firstPath))));
    for (int i = 0; i < LONG_LITERALS; i++) {
      var literal = new BsonString(PADDING + String.format(Locale.ROOT, "%04d", i));
      var args = new BsonArray(List.of(firstPath, literal));
      alternatives.add(new BsonDocument("$eq", args));
    }
    var body =
        BsonDocument.parse(
            """
            {scoreDetails:true, sort:{rank:1},
             computedFields:{alias:{$cond:['$matched',0,1]},domestic:{$eq:['$area','US']}},
             compound:{must:[{equals:{path:'alias',value:1}}],
                       should:[{equals:{path:'domestic',value:true,score:{constant:{value:5}}}}]}}
            """);
    body.getDocument("computedFields").put("matched", new BsonDocument("$or", alternatives));
    return (OperatorQuery)
        SearchQuery.fromBson(
            BsonUtils.documentToRaw(body),
            DEFAULT_OPTIONS,
            new SearchQueryParseOptions(false, false, true, true));
  }

  private static void checkReplay(
      LuceneSearchQueryFactoryDistributor factory,
      OperatorQuery parsed,
      IndexReader reader,
      CountingReader first,
      CountingReader second)
      throws Exception {
    var binding =
        Optional.of(factory.bindComputed(parsed.computedFields().orElseThrow(), true, true));
    var query =
        factory.createQuery(
            parsed.operator(),
            reader,
            parsed.returnScope(),
            DEFAULT_OPTIONS,
            Optional.empty(),
            binding);
    var sort =
        factory
            .createSort(
                parsed.sortSpec(),
                Optional.empty(),
                FieldToSortableTypesMapping.create(reader),
                parsed.returnScope(),
                DEFAULT_OPTIONS,
                Optional.empty(),
                false,
                reader,
                true,
                binding)
            .orElseThrow();
    var manager =
        LuceneScoreDetailsManager.getScoreDetailsManagerIfPresent(
                parsed.scoreDetails(), query, DEFAULT_OPTIONS)
            .orElseThrow();
    var searcher = new IndexSearcher(reader);
    var grouped = searcher.search(query, 2 * ROWS, Sort.INDEXORDER, true);
    var ranked = searcher.search(query, 2 * ROWS, sort, true);
    // Finish the control on the second leaf so replay always starts cold on the first leaf.
    var byDoc = manager.getScoreDetails(searcher, grouped);
    var reversed =
        new TopDocs(
            grouped.totalHits, List.of(grouped.scoreDocs).reversed().toArray(ScoreDoc[]::new));
    first.seeks = 0;
    second.seeks = 0;

    var details = manager.getScoreDetails(searcher, ranked);

    assertInterleavedScores(ranked, details, byDoc);
    // Each column's short miss, all long literals, and the optional scoring term.
    assertThat(first.seeks).isEqualTo(COLUMNS + LONG_LITERALS + 1);
    assertThat(second.seeks).isEqualTo(COLUMNS + LONG_LITERALS + 1);

    // A second batch on the same manager starts at the opposite end of the index.
    first.seeks = 0;
    second.seeks = 0;
    assertThat(manager.getScoreDetails(searcher, reversed)).isEqualTo(byDoc.reversed());
    assertThat(first.seeks).isEqualTo(COLUMNS + LONG_LITERALS + 1);
    assertThat(second.seeks).isEqualTo(COLUMNS + LONG_LITERALS + 1);
  }

  private static void assertInterleavedScores(
      TopDocs ranked, List<ScoreDetails> details, List<ScoreDetails> byDoc) {
    assertThat(ranked.scoreDocs).hasLength(2 * ROWS);
    assertThat(details).hasSize(2 * ROWS);
    assertThat(byDoc).hasSize(2 * ROWS);
    for (int slot = 0; slot < ranked.scoreDocs.length; slot++) {
      int doc = slot / 2 + (slot % 2) * ROWS;
      float score = slot % 2 == 0 ? 6f : 1f;
      assertThat(ranked.scoreDocs[slot].doc).isEqualTo(doc);
      assertThat(ranked.scoreDocs[slot].score).isEqualTo(score);
      assertThat(details.get(slot).getValue()).isEqualTo(score);
      assertThat(details.get(slot).getDetails()).isNotEmpty();
      assertThat(details.get(slot)).isEqualTo(byDoc.get(doc));
    }
  }

  private static final class CountingReader extends FilterLeafReader {
    int seeks;

    CountingReader(LeafReader reader) {
      super(reader);
    }

    @Override
    public Terms terms(String field) throws IOException {
      var terms = super.terms(field);
      if (terms == null || !FieldName.TypeField.TOKEN.isTypeOf(field)) {
        return terms;
      }
      return new FilterTerms(terms) {
        @Override
        public TermsEnum iterator() throws IOException {
          return new FilterTermsEnum(super.iterator()) {
            @Override
            public boolean seekExact(BytesRef term) throws IOException {
              CountingReader.this.seeks++;
              return super.seekExact(term);
            }
          };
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
  }
}
