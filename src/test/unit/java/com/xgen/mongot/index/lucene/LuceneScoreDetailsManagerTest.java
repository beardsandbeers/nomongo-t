package com.xgen.mongot.index.lucene;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.ScoreDetails;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.ingestion.BsonDocumentProcessor;
import com.xgen.mongot.index.lucene.document.DefaultIndexingPolicy;
import com.xgen.mongot.index.lucene.query.ComputedBinding;
import com.xgen.mongot.index.lucene.query.LuceneSearchQueryFactoryDistributor;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.lucene.util.LuceneDocumentIdEncoder;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.OperatorQuery;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.SearchQueryParseOptions;
import com.xgen.mongot.index.query.counts.Count;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.testing.mongot.index.ScoreDetailsBuilder;
import com.xgen.testing.mongot.index.analyzer.AnalyzerRegistryBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.lucene.synonym.SynonymRegistryBuilder;
import com.xgen.testing.mongot.index.query.QueryOptimizationFlagsBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LRUQueryCache;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopFieldCollectorManager;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.junit.Assert;
import org.junit.Test;

public class LuceneScoreDetailsManagerTest {
  @FunctionalInterface
  private interface ReplayCheck {
    void run(ReplayIndex fixture) throws Exception;
  }

  private static void withReplayIndex(ReplayCheck check) throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("storedSource", BsonBoolean.TRUE);
    definition.put(
        "mappings",
        BsonDocument.parse(
            "{fields:{tag:{type:'token'},rare:{type:'boolean'},selected:{type:'boolean'}}}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var flags = FeatureFlags.withQueryFeaturesEnabled();
    var format = IndexFormatVersion.CURRENT;
    var metrics = SearchIndex.mockMetricsFactory();
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            format,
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
              index.createFieldDefinitionResolver(format),
              new IndexMetricsUpdater.IndexingMetricsUpdater(metrics, IndexDefinition.Type.SEARCH),
              flags);
      for (int i = 0; i < 128; i++) {
        var row = BsonDocument.parse(i % 2 == 0 ? "{tag:'held'}" : "{tag:'ready'}");
        row.put("_id", new BsonInt32(i));
        if (i % 2 == 1) {
          row.put("selected", BsonBoolean.TRUE);
        }
        if (i == 1 || i == 2) {
          row.put("rare", BsonBoolean.TRUE);
        }
        var block = policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(row.get("_id")));
        BsonDocumentProcessor.process(BsonUtils.documentToRaw(row), block);
        writer.addDocuments(block.buildBlock());
        if (i == 63) {
          writer.commit();
        }
      }
      try (var reader = DirectoryReader.open(writer)) {
        for (boolean cached : List.of(false, true)) {
          var searcher =
              LuceneIndexSearcher.create(
                  reader,
                  Optional::empty,
                  Optional.empty(),
                  Optional.empty(),
                  false,
                  false,
                  Optional.empty());
          searcher.setQueryCache(cached ? new LRUQueryCache(16, 1 << 20) : null);
          check.run(new ReplayIndex(index, factory, searcher));
        }
      }
    }
  }

  private record ReplayIndex(
      SearchIndexDefinition index,
      LuceneSearchQueryFactoryDistributor factory,
      LuceneIndexSearcher searcher) {
    ReplayQuery compile(BsonDocument body) throws Exception {
      var options = QueryOptimizationFlags.DEFAULT_OPTIONS;
      var parsed =
          (OperatorQuery)
              SearchQuery.fromBson(
                  body, options, new SearchQueryParseOptions(false, false, true, true));
      var binding =
          Optional.of(
              new ComputedBinding(parsed.computedFields().orElseThrow(), this.index, false, false));
      var reader = this.searcher.getIndexReader();
      var query =
          this.factory.createQuery(
              parsed.operator(), reader, parsed.returnScope(), options, Optional.empty(), binding);
      var sort =
          this.factory.createSort(
              parsed.sortSpec(),
              Optional.empty(),
              this.searcher.getFieldToSortableTypesMapping(),
              parsed.returnScope(),
              options,
              Optional.empty(),
              false,
              reader,
              false,
              binding);
      return new ReplayQuery(query, sort);
    }

    LuceneIndexSearcherReference reference() {
      var reference = mock(LuceneIndexSearcherReference.class);
      when(reference.getIndexSearcher()).thenReturn(this.searcher);
      return reference;
    }
  }

  private record ReplayQuery(Query query, Optional<Sort> sort) {
    LuceneOperatorSearchManager sortedManager(LuceneIndexSearcher searcher) {
      assertThat(this.sort).isPresent();
      var planned =
          LuceneSearchIndexReader.prepareSortedHitQuery(
              this.query, this.sort, searcher, mock(DynamicFeatureFlagRegistry.class), true);
      return new LuceneOperatorSearchManager(planned, Count.DEFAULT, this.sort, Optional.empty());
    }
  }

  private static BsonDocument selectiveFilter(int minimum) {
    return BsonDocument.parse(
        """
        {sort:{tag:1},computedFields:{danger:{$divide:[1,0]},safe:{$add:[1,1,1,1]}},
         compound:{must:[{exists:{path:'rare',score:{boost:{value:3.5}}}}],
           filter:[{compound:{minimumShouldMatch:%d,should:[
             {compound:{minimumShouldMatch:2,should:[
               {equals:{path:'tag',value:'ready'}},{exists:{path:'danger'}}]}},
             {exists:{path:'safe'}}]}}]}}
        """
            .formatted(minimum));
  }

  @Test
  public void scoreDetails_selectiveFilterReplayKeepsCollectedHits() throws Exception {
    withReplayIndex(
        fixture -> {
          var searcher = fixture.searcher;
          for (int minimum : List.of(1, 2)) {
            var query = fixture.compile(selectiveFilter(minimum)).query;
            if (minimum == 2) {
              var error =
                  Assert.assertThrows(
                      ComputedFields.EvaluationException.class, () -> searcher.search(query, 10));
              assertThat(error).hasMessageThat().contains("divide by zero");
              continue;
            }
            // The rare lead favors doc values during collection. Replaying the filter
            // independently favors postings and can reach the division for the first hit.
            var hits = searcher.search(query, 10);
            assertThat(hits.scoreDocs).hasLength(2);
            assertThat(hits.scoreDocs[0].doc).isEqualTo(1);
            assertThat(hits.scoreDocs[1].doc).isEqualTo(2);
            assertThat(hits.scoreDocs[0].score).isEqualTo(3.5f);
            var details = new LuceneScoreDetailsManager(query).getScoreDetails(searcher, hits);
            assertThat(details).hasSize(2);
            assertThat(details.get(0).getValue()).isEqualTo(hits.scoreDocs[0].score);
            assertThat(details.get(0).getDescription())
                .isEqualTo("Collected score (computed clause details unavailable)");
            assertThat(details.get(0).getDetails()).isEmpty();
            assertThat(details.get(1).getValue()).isEqualTo(hits.scoreDocs[1].score);
            assertThat(details.get(1).getDetails()).isNotEmpty();
          }
        });
  }

  @Test
  public void fieldSortedCollectionSkipsDivisionOnExcludedRow() throws Exception {
    withReplayIndex(
        fixture -> {
          var body =
              BsonDocument.parse(
                  """
                  {sort:{tag:1},computedFields:{g:{$gt:['$_id',0]}, opt:1, r:{$divide:[1,'$_id']}},
                   compound:{must:[{compound:{must:[{equals:{path:'g',value:true}}],
                                      should:[{equals:{path:'opt',value:1}}]}},
                                   {equals:{path:'r',value:1}}]}}
                  """);
          var hits =
              fixture
                  .compile(body)
                  .sortedManager(fixture.searcher)
                  .initialSearch(fixture.reference(), 2)
                  .topDocs
                  .scoreDocs;
          assertThat(hits).hasLength(1);
          assertThat(hits[0].doc).isEqualTo(1);
        });
  }

  @Test
  public void sortedPagesPreserveScoresAndRequiredErrors() throws Exception {
    withReplayIndex(
        fixture -> {
          var reference = fixture.reference();
          for (String occurrence : List.of("filter", "must")) {
            for (int minimum : List.of(1, 2)) {
              var body =
                  BsonDocument.parse(
                      """
                      {sort:{tag:1},computedFields:{benign:{$divide:[1,1]},fault:{$add:[0,{$divide:[1,0]}]}},
                       compound:{filter:[],
                         must:[{exists:{path:'selected',score:{boost:{value:3.5}}}}],
                         should:[{exists:{path:'rare',score:{boost:{value:0.75}}}}]}}
                      """);
              body.getDocument("compound")
                  .getArray(occurrence)
                  .add(
                      BsonDocument.parse(
                          """
                          {compound:{minimumShouldMatch:%d,should:[
                            {compound:{minimumShouldMatch:2,should:[
                              {equals:{path:'tag',value:'ready'}},{exists:{path:'benign'}}]}},
                            {exists:{path:'fault'}}]}}
                          """
                              .formatted(minimum)));
              var compiled = fixture.compile(body);
              var manager = compiled.sortedManager(fixture.searcher);
              if (minimum == 2 || occurrence.equals("must")) {
                var error =
                    Assert.assertThrows(
                        ComputedFields.EvaluationException.class,
                        () -> manager.initialSearch(reference, 7));
                assertThat(error).hasMessageThat().contains("divide by zero");
                continue;
              }
              var control = fixture.searcher.search(compiled.query, 128);
              assertThat(control.scoreDocs).hasLength(64);
              assertThat(control.scoreDocs[0].score).isEqualTo(4.25f);
              @Var var page = manager.initialSearch(reference, 7).topDocs;
              assertThat(page.totalHits.value()).isEqualTo(64);
              for (int i = 0; i < 64; ) {
                assertThat(page.scoreDocs).hasLength(Math.min(7, 64 - i));
                for (var hit : page.scoreDocs) {
                  assertThat(hit.doc).isEqualTo(2 * i + 1);
                  assertThat(hit.score).isEqualTo(i == 0 ? 4.25f : 3.5f);
                  i++;
                }
                page =
                    manager.getMoreTopDocs(reference, page.scoreDocs[page.scoreDocs.length - 1], 7);
              }
              assertThat(page.scoreDocs).isEmpty();
            }
          }
        });
  }

  @Test
  public void sortedScoreReplayWithWarmingPhysicalCache() throws Exception {
    withReplayIndex(
        fixture -> {
          var allowed = new AtomicBoolean();
          var searcher = fixture.searcher;
          var cache = new LRUQueryCache(128, 1 << 20, leaf -> true, Float.POSITIVE_INFINITY);
          searcher.setQueryCache(cache);
          searcher.setQueryCachingPolicy(
              new QueryCachingPolicy() {
                @Override
                public void onUse(Query query) {}

                @Override
                public boolean shouldCache(Query query) {
                  return allowed.get();
                }
              });
          var sibling = LuceneIndexSearcher.create(searcher);
          sibling.setQueryCachingPolicy(searcher.getQueryCachingPolicy());
          var manager = fixture.compile(selectiveFilter(1)).sortedManager(searcher);
          var hits =
              searcher.search(
                  manager.getLuceneQuery(), manager.createCollectorManager(10, Integer.MAX_VALUE));
          assertThat(hits.scoreDocs).hasLength(2);
          allowed.set(true);
          var physical =
              fixture.compile(
                      BsonDocument.parse(
                          "{computedFields:{unused:1},equals:{path:'tag',value:'ready'}}"))
                  .query;
          sibling.search(
              physical, new TopFieldCollectorManager(Sort.INDEXORDER, 1, Integer.MAX_VALUE));
          assertThat(cache.getCacheCount()).isGreaterThan(0L);
          manager.maybePopulateScores(searcher, hits.scoreDocs);
          assertThat(hits.scoreDocs[0].doc).isEqualTo(2);
          assertThat(hits.scoreDocs[1].doc).isEqualTo(1);
          assertThat(hits.scoreDocs[0].score).isEqualTo(3.5f);
          assertThat(hits.scoreDocs[1].score).isEqualTo(3.5f);
        });
  }

  @Test
  public void optionalScoringErrorOnLaterWinnerDoesNotFailOpeningPage() throws Exception {
    withReplayIndex(
        fixture -> {
          var body =
              BsonDocument.parse(
                  """
                  {sort:{tag:1},computedFields:{adjustment:{$divide:[1,{$subtract:["$_id",3]}]}},
                   compound:{must:[{exists:{path:'selected',score:{boost:{value:3.5}}}}],
                     should:[{exists:{path:'adjustment',score:{boost:{value:0.75}}}}]}}
                  """);
          var manager = fixture.compile(body).sortedManager(fixture.searcher);
          var reference = fixture.reference();
          var first = manager.initialSearch(reference, 1).topDocs;
          assertThat(first.scoreDocs).hasLength(1);
          assertThat(first.scoreDocs[0].doc).isEqualTo(1);
          assertThat(first.scoreDocs[0].score).isEqualTo(4.25f);
          var error =
              Assert.assertThrows(
                  ComputedFields.EvaluationException.class,
                  () -> manager.getMoreTopDocs(reference, first.scoreDocs[0], 1));
          assertThat(error).hasMessageThat().contains("divide by zero");
        });
  }

  @Test
  public void testPlaceholderExplanationWhenIndexSearcherExplainReturnsNull() throws IOException {
    Query query = mock(Query.class);
    String queryName = "cool_query";
    doReturn(queryName).when(query).toString();

    IndexSearcher indexSearcher = mock(IndexSearcher.class);
    when(indexSearcher.rewrite(any(Query.class))).thenAnswer(call -> call.getArgument(0));
    doReturn(null).when(indexSearcher).explain(any(Query.class), anyInt());

    int score = 1;
    List<ScoreDetails> scoreDetails =
        new LuceneScoreDetailsManager(query)
            .getScoreDetails(
                indexSearcher,
                new TopDocs(
                    new TotalHits(1L, TotalHits.Relation.EQUAL_TO),
                    new ScoreDoc[] {new ScoreDoc(0, score)}));
    Assert.assertEquals(1, scoreDetails.size());
    ScoreDetails scoreDetail = scoreDetails.get(0);

    Assert.assertEquals(score, scoreDetail.getValue(), 0d);
    Assert.assertEquals(queryName, scoreDetail.getDescription());
  }

  @Test
  public void testPlaceholderExplanationWhenIndexSearcherThrowsNullPointerException()
      throws IOException {
    Query query = mock(Query.class);
    String queryName = "cool_query";
    doReturn(queryName).when(query).toString();

    IndexSearcher indexSearcher = mock(IndexSearcher.class);
    when(indexSearcher.rewrite(any(Query.class))).thenAnswer(call -> call.getArgument(0));
    doThrow(NullPointerException.class).when(indexSearcher).explain(any(Query.class), anyInt());

    int score = 1;
    List<ScoreDetails> scoreDetails =
        new LuceneScoreDetailsManager(query)
            .getScoreDetails(
                indexSearcher,
                new TopDocs(
                    new TotalHits(1L, TotalHits.Relation.EQUAL_TO),
                    new ScoreDoc[] {new ScoreDoc(0, score)}));
    Assert.assertEquals(1, scoreDetails.size());
    ScoreDetails scoreDetail = scoreDetails.get(0);

    Assert.assertEquals(score, scoreDetail.getValue(), 0d);
    Assert.assertEquals(queryName, scoreDetail.getDescription());
  }

  @Test
  public void testPlaceholderExplanationWhenIndexSearcherThrowsUnsupportedOperationException()
      throws IOException {
    Query query = mock(Query.class);
    String queryName = "cool_query";
    doReturn(queryName).when(query).toString();

    IndexSearcher indexSearcher = mock(IndexSearcher.class);
    when(indexSearcher.rewrite(any(Query.class))).thenAnswer(call -> call.getArgument(0));
    doThrow(UnsupportedOperationException.class)
        .when(indexSearcher)
        .explain(any(Query.class), anyInt());

    int score = 1;
    List<ScoreDetails> scoreDetails =
        new LuceneScoreDetailsManager(query)
            .getScoreDetails(
                indexSearcher,
                new TopDocs(
                    new TotalHits(1L, TotalHits.Relation.EQUAL_TO),
                    new ScoreDoc[] {new ScoreDoc(0, score)}));
    Assert.assertEquals(1, scoreDetails.size());
    ScoreDetails scoreDetail = scoreDetails.get(0);

    Assert.assertEquals(score, scoreDetail.getValue(), 0d);
    Assert.assertEquals(queryName, scoreDetail.getDescription());
  }

  @Test
  public void testSuccessfulThenNullThenExceptionalExplain() throws IOException {
    Query query = mock(Query.class);
    String queryName = "cool_query";
    doReturn(queryName).when(query).toString();

    IndexSearcher indexSearcher = mock(IndexSearcher.class);
    when(indexSearcher.rewrite(any(Query.class))).thenAnswer(call -> call.getArgument(0));
    String successfulDescription = "successful explain";
    when(indexSearcher.explain(any(Query.class), anyInt()))
        .thenReturn(Explanation.match(10f, successfulDescription))
        .thenThrow(UnsupportedOperationException.class)
        .thenReturn(null);

    List<ScoreDetails> expected =
        List.of(
            ScoreDetailsBuilder.builder().value(10f).description(successfulDescription).build(),
            ScoreDetailsBuilder.builder().value(5f).description(queryName).build(),
            ScoreDetailsBuilder.builder().value(1f).description(queryName).build());

    List<ScoreDetails> actual =
        new LuceneScoreDetailsManager(query)
            .getScoreDetails(
                indexSearcher,
                new TopDocs(
                    new TotalHits(1L, TotalHits.Relation.EQUAL_TO),
                    List.of(new ScoreDoc(0, 10f), new ScoreDoc(1, 5f), new ScoreDoc(2, 1f))
                        .toArray(ScoreDoc[]::new)));

    Assert.assertEquals(expected, actual);
  }

  @Test
  public void testOmitSearchDocumentResultOmitsScoreDetails() {
    assertThat(
            LuceneScoreDetailsManager.getScoreDetailsManagerIfPresent(
                true,
                mock(Query.class),
                QueryOptimizationFlagsBuilder.builder().omitSearchDocumentResults(true).build()))
        .isEmpty();
  }

  @Test
  public void testScoreDetailsFalseOmitsScoreDetails() {
    assertThat(
            LuceneScoreDetailsManager.getScoreDetailsManagerIfPresent(
                false, mock(Query.class), QueryOptimizationFlags.DEFAULT_OPTIONS))
        .isEmpty();
  }
}
