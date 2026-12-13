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
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.ComputedBinding;
import com.xgen.mongot.index.lucene.query.LuceneSearchQueryFactoryDistributor;
import com.xgen.mongot.index.lucene.query.ScoreDetailsWrappedQuery;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.lucene.util.LuceneDocumentIdEncoder;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.index.query.OperatorQuery;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.SearchQueryParseOptions;
import com.xgen.mongot.index.query.counts.Count;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.testing.mongot.index.ScoreDetailsBuilder;
import com.xgen.testing.mongot.index.analyzer.AnalyzerRegistryBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.lucene.synonym.SynonymRegistryBuilder;
import com.xgen.testing.mongot.index.query.QueryOptimizationFlagsBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ref.Reference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FilterSortedSetDocValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.FieldDoc;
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
    withReplayIndex(true, check);
  }

  private static void withReplayIndex(boolean storeSource, ReplayCheck check) throws Exception {
    var rows = new ArrayList<BsonDocument>();
    for (int i = 0; i < 128; i++) {
      var row = BsonDocument.parse(i % 2 == 0 ? "{tag:'held'}" : "{tag:'ready'}");
      if (i % 2 == 1) {
        row.put("selected", BsonBoolean.TRUE);
      }
      if (i == 1 || i == 2) {
        row.put("rare", BsonBoolean.TRUE);
      }
      rows.add(row);
    }
    withReplayIndex(storeSource, rows, check);
  }

  private static void withReplayIndex(
      boolean storeSource, List<BsonDocument> rows, ReplayCheck check) throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("storedSource", BsonBoolean.valueOf(storeSource));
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
      for (int i = 0; i < rows.size(); i++) {
        var row = rows.get(i).clone().append("_id", new BsonInt32(i));
        var block = policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(row.get("_id")));
        BsonDocumentProcessor.process(BsonUtils.documentToRaw(row), block);
        writer.addDocuments(block.buildBlock());
        if (i == 63) {
          writer.commit();
        }
      }
      try (var reader = DirectoryReader.open(writer)) {
        for (boolean cached : List.of(false, true)) {
          var searcher = replaySearcher(reader);
          searcher.setQueryCache(cached ? new LRUQueryCache(16, 1 << 20) : null);
          check.run(new ReplayIndex(index, factory, searcher));
        }
      }
    }
  }

  private static LuceneIndexSearcher replaySearcher(IndexReader reader) throws IOException {
    return LuceneIndexSearcher.create(
        reader,
        Optional::empty,
        Optional.empty(),
        Optional.empty(),
        false,
        false,
        Optional.empty());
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
  public void getScoreDetails_interleavedLeaves_resolvesEachTermOnceAndPreservesScores()
      throws Exception {
    var paths =
        IntStream.range(0, ComputedTokenReplayFixture.COLUMNS).mapToObj(i -> "label" + i).toList();

    ComputedTokenReplayFixture.assertReplay(paths);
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

    assertThat(paths).hasSize(ComputedTokenReplayFixture.COLUMNS);
    assertThat(paths).containsNoDuplicates();
    assertThat(paths.stream().map(String::length).distinct()).containsExactly(4096);
    assertThat(paths.stream().map(String::hashCode).distinct().count()).isEqualTo(1);

    ComputedTokenReplayFixture.assertReplay(paths);
  }

  @Test
  public void getScoreDetails_interleavedTokenAlias_restoresEveryOriginalSlot() throws Exception {
    withReplayIndex(
        fixture -> {
          var query = tokenAlias(fixture);
          var searcher = new RecordingSearcher(fixture.searcher);
          searcher.mixedFailures = true;
          var hits = interleavedHits();
          var original = hits.scoreDocs.clone();

          var actual = new LuceneScoreDetailsManager(query).getScoreDetails(searcher, hits);

          assertThat(searcher.visits).containsExactly(2, 3, 3, 4, 65, 67, 81).inOrder();
          assertThat(hits.scoreDocs).asList().containsExactlyElementsIn(original).inOrder();
          assertThat(((FieldDoc) hits.scoreDocs[0]).fields).asList().containsExactly(42);
          assertThat(hits.scoreDocs[0].shardIndex).isEqualTo(2);
          assertThat(actual)
              .containsExactly(
                  new ScoreDetails(
                      65f, "parent", List.of(new ScoreDetails(5f, "child", List.of()))),
                  new ScoreDetails(8f, query.toString(), List.of()),
                  new ScoreDetails(7f, query.toString(), List.of()),
                  new ScoreDetails(
                      6f, "Collected score (computed clause details unavailable)", List.of()),
                  new ScoreDetails(5f, query.toString(), List.of()),
                  new ScoreDetails(4f, query.toString(), List.of()),
                  new ScoreDetails(1f, query.toString(), List.of()))
              .inOrder();
        });
  }

  @Test
  public void getScoreDetails_singleTokenReadFailure_keepsCollectedScore() throws Exception {
    withReplayIndex(
        false,
        fixture -> {
          var query =
              fixture.compile(
                      BsonDocument.parse(
                          """
                          {computedFields:{ready:{$eq:['$tag','ready']}},
                           equals:{path:'ready',value:true},scoreDetails:true}
                          """))
                  .query;
          var hits = fixture.searcher.search(query, 1);

          assertThat(hits.scoreDocs[0].doc).isEqualTo(1);
          assertThat(hits.scoreDocs[0].score).isEqualTo(1f);

          assertTokenReadFailure(fixture, query, hits, 0);
        });
  }

  @Test
  public void getScoreDetails_optionalTokenReadFailure_preservesReversedSlotsAndCleanMiss()
      throws Exception {
    withReplayIndex(
        false,
        fixture -> {
          var query =
              fixture.compile(
                      BsonDocument.parse(
                          """
                          {computedFields:{ready:{$eq:['$tag','ready']}},scoreDetails:true,
                           compound:{must:[{exists:{path:'rare'}}],
                             should:[{equals:{path:'ready',value:true,
                                              score:{constant:{value:5}}}}]}}
                          """))
                  .query;
          var hits = fixture.searcher.search(query, 2);

          assertThat(hits.scoreDocs[0].doc).isEqualTo(1);
          assertThat(hits.scoreDocs[0].score).isEqualTo(6f);
          assertThat(hits.scoreDocs[1].doc).isEqualTo(2);
          assertThat(hits.scoreDocs[1].score).isEqualTo(1f);

          var reversed =
              new TopDocs(hits.totalHits, new ScoreDoc[] {hits.scoreDocs[1], hits.scoreDocs[0]});

          assertTokenReadFailure(fixture, query, reversed, 1);
        });
  }

  private static void assertTokenReadFailure(
      ReplayIndex fixture, Query query, TopDocs hits, int failedSlot) throws IOException {
    var manager = new LuceneScoreDetailsManager(query);
    var clean = manager.getScoreDetails(fixture.searcher, hits);
    // All selected hits are on the first leaf. Give replay its own view of that leaf so
    // collection cannot warm the column, and fail below the real explanation wrappers.
    var leaf = fixture.searcher.getIndexReader().leaves().getFirst().reader();
    int initialRefs = leaf.getRefCount();
    try (var reader = new FailingTokenReader(leaf, FailurePoint.OPEN)) {
      var searcher = new IndexSearcher(reader);
      var expected = new ArrayList<>(clean);
      expected.set(
          failedSlot,
          new ScoreDetails(hits.scoreDocs[failedSlot].score, query.toString(), List.of()));

      var details = manager.getScoreDetails(searcher, hits);

      assertThat(reader.failed).isTrue();
      assertThat(details).containsExactlyElementsIn(expected).inOrder();
      assertThat(manager.getScoreDetails(searcher, hits)).isEqualTo(clean);
    }
    assertThat(leaf.getRefCount()).isEqualTo(initialRefs);
  }

  @Test
  public void getScoreDetails_failedAdvance_keepsEarlierMatchOnNextPage() throws Exception {
    var rows =
        List.of(
            BsonDocument.parse("{tag:'US'}"),
            BsonDocument.parse("{tag:'US',rare:true}"),
            BsonDocument.parse("{tag:'CA'}"));

    assertPageAfterFailedAdvance(rows, "$eq", 0);
  }

  @Test
  public void getScoreDetails_failedAdvance_keepsNegatedMatchOffNextPage() throws Exception {
    var rows =
        List.of(
            BsonDocument.parse("{tag:'US'}"),
            BsonDocument.parse("{tag:'CA',rare:true}"),
            BsonDocument.parse("{tag:'US'}"),
            BsonDocument.parse("{tag:'CA'}"));

    assertPageAfterFailedAdvance(rows, "$ne", 3);
  }

  private static BsonDocument tokenPageQuery(String comparison) {
    return BsonDocument.parse(
        """
        {computedFields:{v:{%s:['$tag','US']}},scoreDetails:true,
         compound:{must:[{equals:{path:'v',value:true}}],should:[{exists:{path:'rare'}}]}}
        """
            .formatted(comparison));
  }

  private static void assertPageAfterFailedAdvance(
      List<BsonDocument> rows, String comparison, int expectedNextDoc) throws Exception {
    withReplayIndex(
        false,
        rows,
        fixture -> {
          var leaf = fixture.searcher.getIndexReader().leaves().getFirst().reader();
          try (var reader = new FailingTokenReader(leaf, FailurePoint.ADVANCE)) {
            var searcher = replaySearcher(reader);
            var index = new ReplayIndex(fixture.index, fixture.factory, searcher);
            var query = index.compile(tokenPageQuery(comparison)).query;
            var reference = index.reference();
            var pages =
                new LuceneOperatorSearchManager(
                    query, Count.DEFAULT, Optional.empty(), Optional.empty());
            // Hold the worker across all three calls so GC cannot hide a stale iterator.
            var workers = ScoreDetailsWrappedQuery.wrap(query).tokenWorkers();
            var first = pages.initialSearch(reference, 1).topDocs;
            int opensAfterCollection = reader.tokenOpens;
            reader.armed = true;

            var details = new LuceneScoreDetailsManager(query).getScoreDetails(searcher, first);
            boolean failedDuringReplay = reader.failed;
            int opensAfterReplay = reader.tokenOpens;
            var next = pages.getMoreTopDocs(reference, first.scoreDocs[0], 1);
            Reference.reachabilityFence(workers);

            assertThat(workers).hasSize(1);
            assertThat(first.scoreDocs[0].doc).isEqualTo(1);
            assertThat(first.totalHits.value()).isEqualTo(2);
            assertThat(opensAfterCollection).isEqualTo(1);
            assertThat(failedDuringReplay).isTrue();
            assertThat(opensAfterReplay).isEqualTo(opensAfterCollection);
            assertThat(details).containsExactly(new ScoreDetails(2f, query.toString(), List.of()));
            assertThat(reader.tokenOpens).isEqualTo(opensAfterReplay + 1);
            assertThat(next.scoreDocs).hasLength(1);
            assertThat(next.scoreDocs[0].doc).isEqualTo(expectedNextDoc);
            assertThat(next.scoreDocs[0].score).isEqualTo(1f);
            assertThat(next.totalHits.value()).isEqualTo(2);
          }
        });
  }

  @Test
  public void getScoreDetails_failedOrdinalRead_retriesFromFirstValue() throws Exception {
    withReplayIndex(
        false,
        List.of(BsonDocument.parse("{tag:['US','ZZ'],rare:true}")),
        fixture -> {
          var query = fixture.compile(tokenPageQuery("$eq")).query;
          var hits = fixture.searcher.search(query, 1);
          var manager = new LuceneScoreDetailsManager(query);
          var clean = manager.getScoreDetails(fixture.searcher, hits);
          var leaf = fixture.searcher.getIndexReader().leaves().getFirst().reader();
          try (var reader = new FailingTokenReader(leaf, FailurePoint.NEXT_ORD)) {
            var searcher = new IndexSearcher(reader);
            var workers = ScoreDetailsWrappedQuery.wrap(query).tokenWorkers();

            var details = manager.getScoreDetails(searcher, hits);
            boolean failedDuringReplay = reader.failed;
            int opensAfterReplay = reader.tokenOpens;
            var retry = manager.getScoreDetails(searcher, hits);
            Reference.reachabilityFence(workers);

            assertThat(workers).hasSize(1);
            assertThat(failedDuringReplay).isTrue();
            assertThat(opensAfterReplay).isEqualTo(1);
            assertThat(details).containsExactly(new ScoreDetails(2f, query.toString(), List.of()));
            assertThat(reader.tokenOpens).isEqualTo(opensAfterReplay + 1);
            assertThat(clean.getFirst().getDetails()).isNotEmpty();
            assertThat(retry).isEqualTo(clean);
          }
        });
  }

  private enum FailurePoint {
    OPEN,
    ADVANCE,
    NEXT_ORD
  }

  private static final class FailingTokenReader extends FilterLeafReader {
    private final FailurePoint point;
    private boolean armed;
    private boolean failed;
    private int tokenOpens;

    FailingTokenReader(LeafReader reader, FailurePoint point) {
      super(reader);
      this.point = point;
      this.armed = point != FailurePoint.ADVANCE;
      reader.incRef();
    }

    private boolean failOnce() {
      if (!this.armed || this.failed) {
        return false;
      }
      this.failed = true;
      return true;
    }

    @Override
    protected void doClose() throws IOException {
      // The fixture owns the leaf across both cache settings. Release only this view's reference.
      this.in.decRef();
    }

    @Override
    public Terms terms(String field) throws IOException {
      if (!FieldName.TypeField.TOKEN.isTypeOf(field)) {
        return super.terms(field);
      }
      // Both postings and ordinal fallback probe terms once when opening a token column.
      this.tokenOpens++;
      if (this.point == FailurePoint.NEXT_ORD) {
        return null;
      }
      if (this.point == FailurePoint.OPEN && failOnce()) {
        throw new IOException("transient token read failure");
      }
      var terms = super.terms(field);
      if (terms == null || this.point != FailurePoint.ADVANCE) {
        return terms;
      }
      return new FilterTerms(terms) {
        @Override
        public TermsEnum iterator() throws IOException {
          return new FilterTermsEnum(super.iterator()) {
            @Override
            public PostingsEnum postings(PostingsEnum reuse, int flags) throws IOException {
              return new FilterPostingsEnum(super.postings(reuse, flags)) {
                @Override
                public int advance(int target) throws IOException {
                  int doc = super.advance(target);
                  if (FailingTokenReader.this.failOnce()) {
                    throw new IOException("failure after advancing the posting");
                  }
                  return doc;
                }
              };
            }
          };
        }
      };
    }

    @Override
    public SortedSetDocValues getSortedSetDocValues(String field) throws IOException {
      var values = super.getSortedSetDocValues(field);
      if (values == null
          || this.point != FailurePoint.NEXT_ORD
          || !FieldName.TypeField.TOKEN.isTypeOf(field)) {
        return values;
      }
      return new FilterSortedSetDocValues(values) {
        @Override
        public long nextOrd() throws IOException {
          long ordinal = super.nextOrd();
          if (FailingTokenReader.this.failOnce()) {
            throw new UncheckedIOException(new IOException("failure after consuming the ordinal"));
          }
          return ordinal;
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

  @Test
  public void getScoreDetails_initialRewriteFailure_retriesInOriginalOrder() throws Exception {
    withReplayIndex(
        fixture -> {
          var query = tokenAlias(fixture);
          var searcher = new RecordingSearcher(fixture.searcher);
          searcher.rewriteFailures = 1;

          var actual =
              new LuceneScoreDetailsManager(query).getScoreDetails(searcher, interleavedHits());

          assertThat(searcher.visits).containsExactly(3, 81, 2, 67, 4, 3).inOrder();
          assertThat(actual.getFirst())
              .isEqualTo(new ScoreDetails(9f, query.toString(), List.of()));
          assertThat(actual.get(1).getValue()).isEqualTo(3f);
        });
  }

  @Test
  public void getScoreDetails_everyRewriteFails_returnsEachCollectedScore() throws Exception {
    withReplayIndex(
        fixture -> {
          var manager = new LuceneScoreDetailsManager(tokenAlias(fixture));
          var searcher = new RecordingSearcher(fixture.searcher);
          var hits = interleavedHits();
          searcher.rewriteFailures = hits.scoreDocs.length;

          var details = manager.getScoreDetails(searcher, hits);

          assertThat(searcher.visits).isEmpty();
          assertThat(searcher.rewriteFailures).isEqualTo(0);
          assertThat(details.stream().map(ScoreDetails::getValue).toList())
              .containsExactly(9f, 8f, 7f, 6f, 5f, 4f, 1f)
              .inOrder();
        });
  }

  @Test
  public void getScoreDetails_cancelDuringFailedRewrite_stopsBeforeRetry() throws Exception {
    assertInterruptedAfterFailure(interleavedHits(), new CancellationException());
  }

  @Test
  public void getScoreDetails_deadlineDuringFailedRewrite_stopsBeforeRetry() throws Exception {
    assertInterruptedAfterFailure(interleavedHits(), new DeadlineExceededException());
  }

  @Test
  public void getScoreDetails_cancelDuringOnlyRewrite_doesNotReturnPlaceholder() throws Exception {
    var hits =
        new TopDocs(
            new TotalHits(1, TotalHits.Relation.EQUAL_TO), new ScoreDoc[] {new ScoreDoc(1, 1f)});

    assertInterruptedAfterFailure(hits, new CancellationException());
  }

  private static void assertInterruptedAfterFailure(TopDocs hits, RuntimeException interruption)
      throws Exception {
    withReplayIndex(
        fixture -> {
          var manager = new LuceneScoreDetailsManager(tokenAlias(fixture));
          var searcher = new RecordingSearcher(fixture.searcher);
          searcher.rewriteFailures = hits.scoreDocs.length;

          try (var ignored =
              QueryCancellation.openScope(
                  () -> {
                    if (searcher.rewriteFailures < hits.scoreDocs.length) {
                      throw interruption;
                    }
                  })) {
            Assert.assertThrows(
                interruption.getClass(), () -> manager.getScoreDetails(searcher, hits));
          }

          assertThat(searcher.rewriteFailures).isEqualTo(hits.scoreDocs.length - 1);
          assertThat(searcher.visits).isEmpty();
          assertThat(manager.getScoreDetails(fixture.searcher, hits))
              .hasSize(hits.scoreDocs.length);
        });
  }

  @Test
  public void getScoreDetails_tokenOnlyUsedBySort_keepsHitOrder() throws Exception {
    withReplayIndex(
        fixture -> {
          var compiled =
              fixture.compile(
                  BsonDocument.parse(
                      """
                      {computedFields:{unused:{$eq:['$tag','unused']},value:{$add:['$_id',1]},
                        priority:{$cond:[{$eq:['$tag','ready']},1,0]}},
                       exists:{path:'value'},sort:{priority:1}}
                      """));
          var hits =
              fixture.searcher.search(compiled.query, 128, compiled.sort.orElseThrow(), true);
          var searcher = new RecordingSearcher(fixture.searcher);
          var original = Arrays.stream(hits.scoreDocs).map(hit -> hit.doc).toList();

          new LuceneScoreDetailsManager(compiled.query).getScoreDetails(searcher, hits);

          assertThat(original).hasSize(128);
          assertThat(original.get(64)).isLessThan(original.get(63));
          assertThat(searcher.visits).containsExactlyElementsIn(original).inOrder();
        });
  }

  @Test
  public void getScoreDetails_deadlineDuringOrdering_stopsBeforeExplaining() throws Exception {
    withReplayIndex(
        fixture -> {
          var manager = new LuceneScoreDetailsManager(tokenAlias(fixture));
          var searcher = new RecordingSearcher(fixture.searcher);
          var docs =
              IntStream.range(0, 1024)
                  .mapToObj(i -> new ScoreDoc(127 - i % 128, 1f))
                  .toArray(ScoreDoc[]::new);
          var hits = new TopDocs(new TotalHits(docs.length, TotalHits.Relation.EQUAL_TO), docs);

          try (var ignored = QueryCancellation.openScope(deadlineOnSecondCheck())) {
            Assert.assertThrows(
                DeadlineExceededException.class, () -> manager.getScoreDetails(searcher, hits));
          }

          assertThat(searcher.visits).isEmpty();
          assertThat(hits.scoreDocs[0].doc).isEqualTo(127);

          var retry = manager.getScoreDetails(searcher, hits);

          assertThat(retry).hasSize(1024);
        });
  }

  private static Runnable deadlineOnSecondCheck() {
    var checks = new AtomicInteger();
    return () -> {
      if (checks.incrementAndGet() == 2) {
        throw new DeadlineExceededException();
      }
    };
  }

  @Test
  public void getScoreDetails_cancelDuringReplay_propagatesAndCanRunAgain() throws Exception {
    assertCancellationAfterFirstExplanation(0, 2);
  }

  @Test
  public void getScoreDetails_cancelAfterSuccessfulRetry_stopsInOriginalOrder() throws Exception {
    // The failed rewrite consumes slot zero. Slot one (doc 3) is explained first.
    assertCancellationAfterFirstExplanation(1, 3);
  }

  private static void assertCancellationAfterFirstExplanation(
      int rewriteFailures, int expectedFirstDoc) throws Exception {
    withReplayIndex(
        fixture -> {
          var manager = new LuceneScoreDetailsManager(tokenAlias(fixture));
          var searcher = new RecordingSearcher(fixture.searcher);
          searcher.rewriteFailures = rewriteFailures;

          try (var ignored =
              QueryCancellation.openScope(
                  () -> {
                    if (!searcher.visits.isEmpty()) {
                      throw new CancellationException();
                    }
                  })) {
            Assert.assertThrows(
                CancellationException.class,
                () -> manager.getScoreDetails(searcher, interleavedHits()));
          }

          assertThat(searcher.visits).containsExactly(expectedFirstDoc);
          assertThat(manager.getScoreDetails(fixture.searcher, interleavedHits())).hasSize(7);
        });
  }

  private static Query tokenAlias(ReplayIndex fixture) throws Exception {
    return fixture.compile(
            BsonDocument.parse(
                """
                {computedFields:{ready:{$eq:['$tag','ready']},
                                 value:{$cond:['$ready',1,0]},alias:'$value'},
                 range:{path:'alias',gte:0}}
                """))
        .query;
  }

  private static TopDocs interleavedHits() {
    var docs =
        new ScoreDoc[] {
          new FieldDoc(65, 9f, new Object[] {42}, 2),
          new ScoreDoc(3, 8f),
          new ScoreDoc(81, 7f),
          new ScoreDoc(2, 6f),
          new ScoreDoc(67, 5f),
          new ScoreDoc(4, 4f),
          new ScoreDoc(3, 1f)
        };
    return new TopDocs(new TotalHits(docs.length, TotalHits.Relation.EQUAL_TO), docs);
  }

  private static final class RecordingSearcher extends IndexSearcher {
    private final List<Integer> visits = new ArrayList<>();
    private int rewriteFailures;
    private boolean mixedFailures;

    RecordingSearcher(IndexSearcher searcher) {
      super(searcher.getIndexReader());
    }

    @Override
    public Query rewrite(Query query) throws IOException {
      if (this.rewriteFailures > 0) {
        this.rewriteFailures--;
        throw new IOException("transient rewrite failure");
      }
      return super.rewrite(query);
    }

    @Override
    public Explanation explain(Query query, int doc) throws IOException {
      this.visits.add(doc);
      if (!this.mixedFailures) {
        return Explanation.match(doc, "doc");
      }
      return switch (doc) {
        case 3 -> null;
        case 81 -> throw new IOException();
        case 2 -> throw new ComputedFields.EvaluationException("optional arithmetic");
        case 67 -> throw new NullPointerException();
        case 4 -> throw new UnsupportedOperationException();
        default -> Explanation.match(doc, "parent", Explanation.match(5f, "child"));
      };
    }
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
