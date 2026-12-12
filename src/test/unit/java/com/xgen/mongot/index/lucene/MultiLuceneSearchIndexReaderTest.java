package com.xgen.mongot.index.lucene;

import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_DYNAMIC_MULTI_FACET_DEFINITION_GENERATION;
import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION;
import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_MULTI_INDEX_PARTITION_DEFINITION_GENERATION;
import static com.xgen.testing.mongot.mock.index.SearchIndex.NUM_PARTITIONS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.google.common.truth.Truth;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.cursor.CursorConfig;
import com.xgen.mongot.cursor.batch.BatchCursorOptions;
import com.xgen.mongot.cursor.batch.BatchSizeStrategy;
import com.xgen.mongot.cursor.batch.BatchSizeStrategySelector;
import com.xgen.mongot.cursor.batch.ConstantBatchSizeStrategy;
import com.xgen.mongot.cursor.batch.QueryCursorOptions;
import com.xgen.mongot.featureflag.Feature;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagConfig;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.BatchProducer;
import com.xgen.mongot.index.CountMetaBatchProducer;
import com.xgen.mongot.index.CountResult;
import com.xgen.mongot.index.DocumentEvent;
import com.xgen.mongot.index.DocumentMetadata;
import com.xgen.mongot.index.FacetBucket;
import com.xgen.mongot.index.FacetInfo;
import com.xgen.mongot.index.FieldExceededLimitsException;
import com.xgen.mongot.index.InitializedSearchIndex;
import com.xgen.mongot.index.MetaResults;
import com.xgen.mongot.index.MeteredSearchIndexReader;
import com.xgen.mongot.index.ReaderClosedException;
import com.xgen.mongot.index.SearchIndexReader;
import com.xgen.mongot.index.SearchIndexReader.SearchProducerAndMetaProducer;
import com.xgen.mongot.index.SearchIndexReader.SearchProducerAndMetaResults;
import com.xgen.mongot.index.definition.FieldDefinition;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.SearchIndexDefinitionGeneration;
import com.xgen.mongot.index.lucene.directory.IndexDirectoryFactory;
import com.xgen.mongot.index.lucene.directory.IndexDirectoryHelper;
import com.xgen.mongot.index.lucene.explain.information.CollectorExplainInformation;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.merge.InstrumentedConcurrentMergeScheduler;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.lucene.searcher.QueryCacheProvider;
import com.xgen.mongot.index.lucene.util.LuceneDocumentIdEncoder;
import com.xgen.mongot.index.lucene.writer.MultiLuceneIndexWriter;
import com.xgen.mongot.index.query.CollectorQuery;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.OperatorQuery;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.SearchQueryParseOptions;
import com.xgen.mongot.index.query.aggregation.SearchAggregationBootstrap;
import com.xgen.mongot.index.query.operators.CompoundOperator;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.points.DatePoint;
import com.xgen.mongot.index.query.points.LongPoint;
import com.xgen.mongot.index.query.sort.SequenceToken;
import com.xgen.mongot.util.AtomicDirectoryRemover;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.mongot.util.Bytes;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.mongot.util.concurrent.Executors;
import com.xgen.mongot.util.concurrent.NamedExecutorService;
import com.xgen.mongot.util.concurrent.NamedScheduledExecutorService;
import com.xgen.mongot.util.regex.RegexInterruptedException;
import com.xgen.mongot.util.regex.RegexLimitExceededException;
import com.xgen.testing.TestUtils;
import com.xgen.testing.mongot.cursor.batch.BatchCursorOptionsBuilder;
import com.xgen.testing.mongot.index.analyzer.AnalyzerRegistryBuilder;
import com.xgen.testing.mongot.index.definition.DateFacetFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.DateFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.DocumentFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.FieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.NumericFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.StringFacetFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.TokenFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.lucene.LuceneConfigBuilder;
import com.xgen.testing.mongot.index.query.CollectorQueryBuilder;
import com.xgen.testing.mongot.index.query.OperatorQueryBuilder;
import com.xgen.testing.mongot.index.query.collectors.CollectorBuilder;
import com.xgen.testing.mongot.index.query.collectors.FacetDefinitionBuilder;
import com.xgen.testing.mongot.index.query.operators.OperatorBuilder;
import com.xgen.testing.mongot.index.query.scores.ScoreBuilder;
import com.xgen.testing.mongot.mock.index.IndexGeneration;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.ThreadInterruptedException;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonMinKey;
import org.bson.BsonNull;
import org.bson.BsonNumber;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;
import org.bson.types.ObjectId;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.theories.DataPoints;
import org.junit.experimental.theories.FromDataPoints;
import org.junit.experimental.theories.Theories;
import org.junit.experimental.theories.Theory;
import org.junit.runner.RunWith;
import org.mockito.Mockito;

@RunWith(Theories.class)
public class MultiLuceneSearchIndexReaderTest {

  private static final FeatureFlags FEATURE_FLAGS =
      FeatureFlags.withDefaults()
          .enable(Feature.FACETING_OVER_TOKEN_FIELDS)
          .enable(Feature.CONCURRENT_INDEX_PARTITION_SEARCH)
          .build();
  private static final FeatureFlags FEATURE_FLAGS_CONCURRENT_DISABLED =
      FeatureFlags.withDefaults().enable(Feature.FACETING_OVER_TOKEN_FIELDS).build();
  private static final Operator EXISTS_OPERATOR =
      OperatorBuilder.exists()
          .path("field1")
          .score(ScoreBuilder.constant().value(1).build())
          .build();
  private static final OperatorQuery QUERY_DEFINITION =
      OperatorQueryBuilder.builder()
          .operator(EXISTS_OPERATOR)
          .index(MOCK_MULTI_INDEX_PARTITION_DEFINITION_GENERATION.getIndexDefinition().getName())
          .returnStoredSource(false)
          .concurrent(true)
          .build();
  private static final OperatorQuery NON_CONCURRENT_QUERY_DEFINITION =
      OperatorQueryBuilder.builder()
          .operator(
              OperatorBuilder.exists()
                  .path("field1")
                  .score(ScoreBuilder.constant().value(1).build())
                  .build())
          .index(MOCK_MULTI_INDEX_PARTITION_DEFINITION_GENERATION.getIndexDefinition().getName())
          .returnStoredSource(false)
          .concurrent(false)
          .build();
  private static final CollectorQuery COLLECTOR_QUERY_DEF =
      CollectorQueryBuilder.builder()
          .collector(
              CollectorBuilder.facet()
                  .operator(EXISTS_OPERATOR)
                  .facetDefinitions(
                      Map.of("facet", FacetDefinitionBuilder.string().path("f").build()))
                  .build())
          .index(
              MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION
                  .getIndexDefinition()
                  .getName())
          .returnStoredSource(false)
          .build();
  private static final CollectorQuery CONCURRENT_FACET_QUERY_DEF =
      CollectorQueryBuilder.builder()
          .collector(
              CollectorBuilder.facet()
                  .operator(EXISTS_OPERATOR)
                  .facetDefinitions(
                      Map.of("facet", FacetDefinitionBuilder.string().path("f").build()))
                  .build())
          .index(
              MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION
                  .getIndexDefinition()
                  .getName())
          .returnStoredSource(false)
          .concurrent(true)
          .build();
  private static final CollectorQuery NON_CONCURRENT_FACET_QUERY_DEF =
      CollectorQueryBuilder.builder()
          .collector(
              CollectorBuilder.facet()
                  .operator(EXISTS_OPERATOR)
                  .facetDefinitions(
                      Map.of("facet", FacetDefinitionBuilder.string().path("f").build()))
                  .build())
          .index(
              MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION
                  .getIndexDefinition()
                  .getName())
          .returnStoredSource(false)
          .concurrent(false)
          .build();
  private static final Date DATE_1 = date(3);
  private static final Date DATE_2 = date(4);
  private static final Date DATE_3 = date(5);
  private static final Date DATE_4 = date(6);
  private InitializedSearchIndex searchIndexWithPartitions;
  private InitializedSearchIndex searchIndexNoPartition;
  private NamedExecutorService concurrentSearchExecutor;

  @DataPoints("allQueryTypes")
  public static Set<QueryType> intermediateOrRegularQuery() {
    return Set.of(QueryType.INTERMEDIATE, QueryType.NON_INTERMEDIATE);
  }

  private static DynamicFeatureFlagRegistry drillSidewaysEnabledRegistry() {
    var registry = DynamicFeatureFlagRegistry.communityDefault();
    registry.updateDynamicFeatureFlags(
        List.of(
            enabledFlag(DynamicFeatureFlags.DRILL_SIDEWAYS_FACETING),
            enabledFlag(DynamicFeatureFlags.COLLECT_MULTI_PARTITION_EMPTY_SEARCH_PRODUCER)));
    return registry;
  }

  private static DynamicFeatureFlagConfig enabledFlag(DynamicFeatureFlags flag) {
    return new DynamicFeatureFlagConfig(
        flag.getName(),
        DynamicFeatureFlagConfig.Phase.ENABLED,
        List.of(),
        List.of(),
        100,
        DynamicFeatureFlagConfig.Scope.MONGOT_CLUSTER);
  }

  private final DynamicFeatureFlagRegistry facetRegistry = drillSidewaysEnabledRegistry();

  private InitializedSearchIndex createSearchIndex(
      SearchIndexDefinitionGeneration defGeneration,
      NamedExecutorService concurrentSearchExecutor,
      FeatureFlags featureFlags)
      throws IOException {
    var folder = TestUtils.getTempFolder();
    var path = folder.getRoot().toPath();
    var indexPath = path.resolve("indexGeneration");
    var metadataPath = path.resolve("indexMapping/indexGeneration");
    var luceneConfig = LuceneConfigBuilder.builder().dataPath(indexPath).build();
    var numPartitions = defGeneration.getIndexDefinition().getNumPartitions();
    var directoryFactory =
        new IndexDirectoryFactory(
            indexPath, metadataPath, luceneConfig, numPartitions, Optional.empty());
    var metricsFactory = SearchIndex.mockMetricsFactory();

    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    var concurrentRescoringExecutor =
        spy(Executors.fixedSizeThreadScheduledExecutor("test", 1, meterRegistry));
    var mergeScheduler = new InstrumentedConcurrentMergeScheduler(meterRegistry);
    mergeScheduler.setMaxMergesAndThreads(10, 10);
    var index =
        LuceneSearchIndex.createDiskBacked(
            indexPath,
            metadataPath,
            luceneConfig,
            featureFlags,
            mergeScheduler,
            new TieredMergePolicy(),
            new QueryCacheProvider.DefaultQueryCacheProvider(),
            mock(NamedScheduledExecutorService.class),
            Optional.of(concurrentSearchExecutor),
            Optional.of(concurrentRescoringExecutor),
            defGeneration.getIndexDefinition(),
            defGeneration.generation().formatVersion.asLucene(),
            AnalyzerRegistryBuilder.empty(),
            new AtomicDirectoryRemover(TestUtils.getTempFolder().getRoot().toPath()),
            metricsFactory,
            Runnable::run);
    return InitializedLuceneSearchIndex.create(
        index,
        defGeneration.getGenerationId(),
        directoryFactory,
        mock(IndexDirectoryHelper.class),
        Optional.empty(),
        featureFlags,
        this.facetRegistry,
        () -> false);
  }

  private static void assertStringBucket(
      List<FacetBucket> facetBuckets, int index, String expectedBucketId, long expectedBucketSize) {
    assertEquals(expectedBucketId, facetBuckets.get(index).getId().asString().getValue());
    assertEquals(expectedBucketSize, facetBuckets.get(index).getCount());
  }

  private static void assertNumericBucket(
      List<FacetBucket> facetBuckets, int index, int expectedBucketId, long expectedBucketSize) {
    assertEquals(expectedBucketId, facetBuckets.get(index).getId().asInt32().getValue());
    assertEquals(expectedBucketSize, facetBuckets.get(index).getCount());
  }

  private static void assertDateBucket(
      List<FacetBucket> facetBuckets, int index, long expectedBucketId, long expectedBucketSize) {
    assertEquals(expectedBucketId, facetBuckets.get(index).getId().asDateTime().getValue());
    assertEquals(expectedBucketSize, facetBuckets.get(index).getCount());
  }

  private static List<BsonDocument> getResults(int docsRequested, BatchProducer searchProducer)
      throws IOException {
    BatchCursorOptions cursorOptions =
        BatchCursorOptionsBuilder.builder().docsRequested(docsRequested).build();
    Bytes sizeLimit = CursorConfig.DEFAULT_BSON_SIZE_SOFT_LIMIT;
    List<BsonDocument> result = new ArrayList<>();
    while (!searchProducer.isExhausted()) {
      searchProducer.execute(sizeLimit, cursorOptions);
      BsonArray array = searchProducer.getNextBatch(sizeLimit);
      for (var value : array.getValues()) {
        result.add(value.asDocument());
      }
    }
    // After exhausted, calling an extra getNextBatch() will return empty.
    searchProducer.execute(sizeLimit, cursorOptions);
    assertTrue(searchProducer.getNextBatch(sizeLimit).isEmpty());
    searchProducer.close();
    return result;
  }

  private static SearchProducerAndMetaResults query(
      InitializedSearchIndex index, SearchQuery queryDefinition)
      throws IOException, InvalidQueryException, InterruptedException {
    return index
        .getReader()
        .query(
            queryDefinition,
            QueryCursorOptions.empty(),
            BatchSizeStrategySelector.forQuery(queryDefinition, QueryCursorOptions.empty()),
            QueryOptimizationFlags.DEFAULT_OPTIONS);
  }

  private static SearchProducerAndMetaProducer intermediateQuery(
      InitializedSearchIndex index, SearchQuery queryDefinition)
      throws IOException, InvalidQueryException, InterruptedException {
    return index
        .getReader()
        .intermediateQuery(
            queryDefinition,
            QueryCursorOptions.empty(),
            BatchSizeStrategySelector.forQuery(queryDefinition, QueryCursorOptions.empty()),
            QueryOptimizationFlags.DEFAULT_OPTIONS);
  }

  private static SearchIndexDefinitionGeneration getSearchIndexDefinitionGeneration(
      DocumentFieldDefinitionBuilder facetIndexMappingsDrillSideways) {
    return IndexGeneration.mockDefinitionGeneration(
        SearchIndex.mockDefinitionBuilder(facetIndexMappingsDrillSideways.dynamic(true).build())
            .numPartitions(SearchIndex.NUM_PARTITIONS)
            .build());
  }

  private static Date date(int dayOfMonth) {
    return new Calendar.Builder()
        .setDate(2025, Calendar.NOVEMBER, dayOfMonth)
        .setTimeOfDay(0, 0, 0, 0)
        .setTimeZone(TimeZone.getTimeZone("GMT"))
        .build()
        .getTime();
  }

  @SuppressWarnings("unchecked")
  private static List<LuceneSearchIndexReader> getUnderlyingReaders(
      MultiLuceneSearchIndexReader multiReader) throws Exception {
    Field readersField = MultiLuceneSearchIndexReader.class.getDeclaredField("readers");
    readersField.setAccessible(true);
    return (List<LuceneSearchIndexReader>) readersField.get(multiReader);
  }

  private static int getCurrentSearcherRefCount(LuceneSearchIndexReader reader) throws Exception {
    Field managerField = LuceneSearchIndexReader.class.getDeclaredField("searcherManager");
    managerField.setAccessible(true);
    Object manager = managerField.get(reader);
    Field currentField = manager.getClass().getSuperclass().getDeclaredField("current");
    currentField.setAccessible(true);
    LuceneIndexSearcher searcher = (LuceneIndexSearcher) currentField.get(manager);
    return searcher.getIndexReader().getRefCount();
  }

  /** Set up resources for test. */
  @Before
  public void setUp() throws Exception {
    this.concurrentSearchExecutor =
        spy(
            Executors.fixedSizeThreadScheduledExecutor(
                "testConcurrentSearchExecutor", 2, new SimpleMeterRegistry()));
    setupIndexWithPartitions(MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION);

    this.searchIndexNoPartition =
        createSearchIndex(
            MOCK_DYNAMIC_MULTI_FACET_DEFINITION_GENERATION,
            this.concurrentSearchExecutor,
            FEATURE_FLAGS);
  }

  private void setupIndexWithPartitions(
      SearchIndexDefinitionGeneration partitionDefinitionGeneration) throws IOException {
    this.searchIndexWithPartitions =
        createSearchIndex(
            partitionDefinitionGeneration, this.concurrentSearchExecutor, FEATURE_FLAGS);
    assertTrue(this.searchIndexWithPartitions.getReader() instanceof MeteredSearchIndexReader);
    assertTrue(
        ((MeteredSearchIndexReader) this.searchIndexWithPartitions.getReader()).unwrap()
            instanceof MultiLuceneSearchIndexReader);
    var multiReader =
        (MultiLuceneSearchIndexReader)
            ((MeteredSearchIndexReader) this.searchIndexWithPartitions.getReader()).unwrap();
    assertEquals(NUM_PARTITIONS, multiReader.numUnderlyingReaders());
  }

  @After
  public void tearDown() throws Exception {
    this.searchIndexWithPartitions.close();
    this.searchIndexNoPartition.close();
    this.concurrentSearchExecutor.shutdown();
  }

  @Theory
  public void testEmptyIndex(@FromDataPoints("allQueryTypes") QueryType queryType)
      throws Exception {
    assertEquals(0, this.searchIndexWithPartitions.getWriter().getNumDocs());
    assertEquals(new ArrayList<BsonDocument>(), queryIndexWithPartitions(queryType));
  }

  @Theory
  public void testIndexHasNoHit(@FromDataPoints("allQueryTypes") QueryType queryType)
      throws Exception {
    BsonDocument bsonDocument = BsonDocument.parse("{_id: 99, a: 'mongo'}");
    addDocument(bsonDocument);
    assertEquals(1, this.searchIndexWithPartitions.getWriter().getNumDocs());
    assertEquals(new ArrayList<BsonDocument>(), queryIndexWithPartitions(queryType));
    checkResultsAreIdenticalWithAndWithoutPartition(queryType);
  }

  @Theory
  public void testIndexHasOneHit(@FromDataPoints("allQueryTypes") QueryType queryType)
      throws Exception {
    BsonDocument bsonDocument = BsonDocument.parse("{_id: 99, field1: 'mongo'}");
    addDocument(bsonDocument);
    assertEquals(1, this.searchIndexWithPartitions.getWriter().getNumDocs());
    List<BsonDocument> expectedResult = List.of(BsonDocument.parse("{_id: 99, $searchScore: 1.0}"));
    assertEquals(expectedResult, queryIndexWithPartitions(queryType));
    checkResultsAreIdenticalWithAndWithoutPartition(queryType);
  }

  @Theory
  public void testIndexHasManyHits(@FromDataPoints("allQueryTypes") QueryType queryType)
      throws Exception {
    int numDocs = 1;
    for (int i = 0; i < numDocs; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d'}", i, i));
      addDocument(bsonDocument);
    }
    assertEquals(numDocs, this.searchIndexWithPartitions.getWriter().getNumDocs());
    assertEquals(numDocs, queryIndexWithPartitions(queryType).size());
    checkResultsAreIdenticalWithAndWithoutPartition(queryType);
  }

  @Test
  public void query_nativeSortWithBooleanAlias_paginatesOnSinglePublicKey() throws Exception {
    SearchAggregationBootstrap.installRegistry();
    var definition = MOCK_DYNAMIC_MULTI_FACET_DEFINITION_GENERATION.getIndexDefinition().toBson();
    definition.put("numPartitions", new BsonInt32(2));
    definition.put("indexFeatureVersion", new BsonInt32(4));
    definition.put("storedSource", BsonBoolean.TRUE);
    definition.put("sort", BsonDocument.parse("{'r.s':1}"));
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {dynamic:{typeSet:'d'},fields:{_id:{type:'number'},
              r:{type:'document',fields:{s:{type:'number',representation:'int64'}}}}}
            """));
    definition.put("typeSets", BsonArray.parse("[{name:'d',types:[{type:'boolean'}]}]"));
    try (var index =
        createSearchIndex(
            IndexGeneration.mockDefinitionGeneration(SearchIndexDefinition.fromBson(definition)),
            this.concurrentSearchExecutor,
            FeatureFlags.withDefaults()
                .enable(Feature.SORTED_INDEX)
                .enable(Feature.SEARCH_AGGREGATION)
                .build())) {
      // IDs 1 and 2 route together. The boolean lands on a different partition.
      addDocumentToIndex(BsonDocument.parse("{_id:1,r:{s:-3}}"), index);
      addDocumentToIndex(BsonDocument.parse("{_id:2,r:{s:2}}"), index);
      addDocumentToIndex(BsonDocument.parse("{_id:3,'r.s':false}"), index);
      addDocumentToIndex(BsonDocument.parse("{_id:4}"), index);
      index.getReader().refresh();
      assertPages(index, "{'r.s':1}", List.of(4, 1, 2, 3));
      assertPages(index, "{'r.s':-1}", List.of(3, 2, 1, 4));
      assertPages(index, "{'r.s':{order:1,noData:'highest'}}", List.of(1, 2, 3, 4));
      assertPages(index, "{'r.s':{order:-1,noData:'highest'}}", List.of(4, 3, 2, 1));
      var firstPage = sortedPage(index, BsonDocument.parse("{exists:{path:'r.s'},sort:{'r.s':1}}"));
      var before =
          BsonDocument.parse(
                  """
                  {sort:{'r.s':1},facet:{operator:{exists:{path:'r.s'}}, facets:{
                    slots:{type:'number',path:'_id',boundaries:[0,10],aggregations:{
                      first:{type:'first',path:'_id'},last:{type:'last',path:'_id'}}}}}}
                  """)
              .append("searchBefore", firstPage.getLast().getString("$searchSequenceToken"));
      var page =
          query(
              index,
              SearchQuery.fromBson(
                  before,
                  QueryOptimizationFlags.DEFAULT_OPTIONS,
                  new SearchQueryParseOptions(false, true, true, true)));
      try (var hits = page.searchBatchProducer) {
        assertEquals(
            List.of(2, 1),
            getResults(1, hits).stream().map(doc -> doc.getInt32("_id").getValue()).toList());
        var groups = page.metaResults.aggregation().orElseThrow().toStandaloneBson().asDocument();
        assertEquals(
            BsonDocument.parse("{_id:0,first:1.0,last:3.0}"),
            groups.getDocument("slots").getArray("buckets").getFirst());
      }

      var old =
          SequenceToken.of(
              new BsonInt32(3),
              new FieldDoc(0, 0, new Object[] {new BsonMinKey(), BsonBoolean.FALSE}));
      var stage =
          BsonDocument.parse("{exists:{path:'_id'},sort:{'r.s':1}}")
              .append("searchAfter", old.toBson());
      var rejected =
          Assert.assertThrows(InvalidQueryException.class, () -> sortedPage(index, stage));
      Truth.assertThat(rejected)
          .hasMessageThat()
          .contains("expected 1 sort fields but token contains 2");
    }
  }

  @Test
  public void query_nativeCompoundSort_paginatesAcrossEmptyAndNullablePartitions()
      throws Exception {
    checkNativeCompoundSort(
        "{type:'number',representation:'int64'}",
        new BsonInt64(10),
        new BsonInt64(Long.MIN_VALUE),
        new BsonInt64(Long.MAX_VALUE));
    checkNativeCompoundSort(
        "{type:'date'}",
        new BsonDateTime(10),
        new BsonDateTime(Long.MIN_VALUE),
        new BsonDateTime(Long.MAX_VALUE));
  }

  private void checkNativeCompoundSort(String type, BsonValue value, BsonValue min, BsonValue max)
      throws Exception {
    var definition = MOCK_DYNAMIC_MULTI_FACET_DEFINITION_GENERATION.getIndexDefinition().toBson();
    definition.put("numPartitions", new BsonInt32(2));
    definition.put("indexFeatureVersion", new BsonInt32(4));
    definition.put("sort", BsonDocument.parse("{k:1,j:1}"));
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{_id:{type:'number'},k:%s,
              j:{type:'number',representation:'int64'}}}
            """
                .formatted(type)));
    try (var index =
        createSearchIndex(
            IndexGeneration.mockDefinitionGeneration(SearchIndexDefinition.fromBson(definition)),
            this.concurrentSearchExecutor,
            FeatureFlags.withDefaults().enable(Feature.SORTED_INDEX).build())) {
      // Both documents route to the same partition. The other reader has no leaf metadata.
      addDocumentToIndex(
          BsonDocument.parse("{_id:1,j:-8}")
              .append("k", new BsonArray(List.of(BsonNull.VALUE, value))),
          index);
      addDocumentToIndex(BsonDocument.parse("{_id:2,j:1}"), index);
      index.getReader().refresh();
      assertPages(index, "{k:1,j:1}", List.of(1, 2));
      addDocumentToIndex(BsonDocument.parse("{_id:3,j:2}").append("k", min), index);
      addDocumentToIndex(BsonDocument.parse("{_id:4,j:0}").append("k", max), index);
      addDocumentToIndex(BsonDocument.parse("{_id:5,k:null,j:-4}"), index);
      index.getReader().refresh();
      var keys = assertPages(index, "{k:1,j:1}", List.of(1, 5, 2, 3, 4));
      assertEquals(
          List.of(new BsonMinKey(), new BsonMinKey(), new BsonMinKey(), min, max),
          keys.stream().map(doc -> doc.get("_0")).toList());
      assertPages(index, "{k:-1,j:-1}", List.of(4, 1, 3, 2, 5));
      assertPages(index, "{k:{order:1,noData:'highest'},j:1}", List.of(3, 1, 4, 5, 2));
      assertPages(index, "{k:{order:-1,noData:'highest'},j:1}", List.of(1, 5, 2, 4, 3));
    }
  }

  private static List<BsonDocument> assertPages(
      InitializedSearchIndex index, String order, List<Integer> ids) throws Exception {
    var stage = BsonDocument.parse("{exists:{path:'_id'},sort:" + order + "}");
    var hits = sortedPage(index, stage);
    assertEquals(ids, hits.stream().map(doc -> doc.getInt32("_id").getValue()).toList());
    for (int i = 0; i < ids.size(); i++) {
      var token = hits.get(i).getString("$searchSequenceToken");
      assertEquals(
          ids.subList(i + 1, ids.size()),
          sortedPage(index, stage.clone().append("searchAfter", token)).stream()
              .map(doc -> doc.getInt32("_id").getValue())
              .toList());
      assertEquals(
          ids.subList(0, i).reversed(),
          sortedPage(index, stage.clone().append("searchBefore", token)).stream()
              .map(doc -> doc.getInt32("_id").getValue())
              .toList());
      assertEquals(
          stage.getDocument("sort").size(), hits.get(i).getDocument("$searchSortValues").size());
    }
    return hits.stream().map(doc -> doc.getDocument("$searchSortValues")).toList();
  }

  private static List<BsonDocument> sortedPage(InitializedSearchIndex index, BsonDocument stage)
      throws Exception {
    var query =
        SearchQuery.fromBson(
            stage,
            QueryOptimizationFlags.DEFAULT_OPTIONS,
            new SearchQueryParseOptions(false, false, true, true));
    var result =
        index
            .getReader()
            .query(
                query,
                new QueryCursorOptions(Optional.empty(), Optional.empty(), true),
                new ConstantBatchSizeStrategy(1),
                QueryOptimizationFlags.DEFAULT_OPTIONS);
    try (var hits = result.searchBatchProducer) {
      return getResults(1, hits);
    }
  }

  @Test
  public void tokenFacetRanksNonemptyLabels() throws Exception {
    SearchAggregationBootstrap.installRegistry();
    this.facetRegistry.updateDynamicFeatureFlags(
        List.of(
            enabledFlag(DynamicFeatureFlags.DRILL_SIDEWAYS_FACETING),
            enabledFlag(DynamicFeatureFlags.ENABLE_EMBEDDED_SCOPED_FACET)));
    var definition = MOCK_DYNAMIC_MULTI_FACET_DEFINITION_GENERATION.getIndexDefinition().toBson();
    definition.put("indexFeatureVersion", new BsonInt32(4));
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{tag:{type:'token'},clean:{type:'token'},team:{type:'token'},
                     _id:{type:'number',representation:'int64'},
                     items:{type:'embeddedDocuments',fields:{tag:{type:'token'}}}}}
            """));
    var flags =
        FeatureFlags.withDefaults()
            .enable(Feature.FACETING_OVER_TOKEN_FIELDS)
            .enable(Feature.NEW_EMBEDDED_SEARCH_CAPABILITIES)
            .enable(Feature.SEARCH_AGGREGATION)
            .build();
    var a = new FacetBucket(new BsonString("a"), 2).toBson();
    var b = new FacetBucket(new BsonString("b"), 1).toBson();
    var c = new FacetBucket(new BsonString("c"), 1).toBson();
    var allIds = List.of(1, 2, 3, 4, 5);
    var selectedIds = List.of(1, 2, 3);
    for (int partitions : List.of(1, 2)) {
      definition.put("numPartitions", new BsonInt32(partitions));
      try (var index =
          createSearchIndex(
              IndexGeneration.mockDefinitionGeneration(SearchIndexDefinition.fromBson(definition)),
              this.concurrentSearchExecutor,
              flags)) {
        for (String row :
            List.of(
                "{_id:1,team:'X',tag:['','a'],clean:'a',items:[{tag:''},{tag:'a'},{tag:'a'}]}",
                "{_id:2,team:'X',tag:'a',clean:'a',items:[{tag:''},{tag:'b'}]}",
                "{_id:3,team:'X',tag:['','b'],clean:'b'}",
                "{_id:4,team:'Y',tag:''}",
                "{_id:5,team:'Z',tag:'c',clean:'c'}")) {
          addDocumentToIndex(BsonDocument.parse(row), index);
        }
        index.getReader().refresh();
        var scoped =
            tokenFacetResult(
                index,
                "{exists:{path:'team'}}",
                BsonDocument.parse(
                    """
                    {first:{type:'string',path:'items.tag',numBuckets:1,embeddedDocument:{
                      path:'items',operator:{exists:{path:'items.tag'}}}}}
                    """),
                allIds);
        assertEquals(
            List.of(new FacetBucket(new BsonString("a"), 1).toBson()),
            scoped.getDocument("first").getArray("buckets").getValues());
        for (String path : List.of("clean", "tag")) {
          var facets =
              BsonDocument.parse(
                  """
                  {first:{type:'string',path:'%1$s',numBuckets:1},
                   all:{type:'string',path:'%1$s',numBuckets:5}}
                  """
                      .formatted(path));
          var ordinary = tokenFacetResult(index, "{exists:{path:'team'}}", facets, allIds);
          var projected =
              tokenFacetResult(
                  index,
                  "{equals:{path:'team',value:'X',doesNotAffect:['first','all']}}",
                  facets,
                  selectedIds);

          // A selection with its own dimension can use the optimized drill-sideways path.
          facets.put("teams", BsonDocument.parse("{type:'string',path:'team'}"));
          var selected =
              tokenFacetResult(
                  index,
                  "{equals:{path:'team',value:'X',doesNotAffect:'teams'}}",
                  facets,
                  selectedIds);
          assertEquals(List.of(a, b), selected.getDocument("all").getArray("buckets").getValues());
          assertEquals(3, selected.getDocument("teams").getArray("buckets").size());

          facets.put(
              "teams",
              BsonDocument.parse(
                  """
                  {type:'string',path:'team',facets:{
                    labels:{type:'string',path:'%s',aggregations:{n:{type:'count'}}}}}
                  """
                      .formatted(path)));
          facets.put(
              "metrics",
              BsonDocument.parse(
                  """
                  {type:'string',path:'%s',aggregations:{sum:{type:'sum',path:'_id'},
                                                       avg:{type:'avg',path:'_id'}}}
                  """
                      .formatted(path)));
          var aggregated = tokenFacetResult(index, "{exists:{path:'team'}}", facets, allIds);
          for (var actual : List.of(ordinary, projected, aggregated)) {
            assertEquals(
                actual.toJson(),
                List.of(a),
                actual.getDocument("first").getArray("buckets").getValues());
            assertEquals(
                actual.toJson(),
                List.of(a, b, c),
                actual.getDocument("all").getArray("buckets").getValues());
          }
          var teams = aggregated.getDocument("teams").getArray("buckets");
          var onlyEmpty = teams.get(1).asDocument();
          assertEquals("Y", onlyEmpty.getString("_id").getValue());
          assertEquals(1L, onlyEmpty.getDocument("count").getNumber("total").longValue());
          assertTrue(onlyEmpty.getDocument("labels").getArray("buckets").isEmpty());
          // Sum and average skip a document with multiple indexed grouping values.
          var firstMetric =
              aggregated.getDocument("metrics").getArray("buckets").get(0).asDocument();
          assertEquals("a", firstMetric.getString("_id").getValue());
          assertEquals(path.equals("tag") ? 2 : 3, firstMetric.getNumber("sum").intValue());
          assertEquals(
              path.equals("tag") ? 2.0 : 1.5, firstMetric.getNumber("avg").doubleValue(), 0.0);
        }
      }
    }
  }

  private static BsonDocument tokenFacetResult(
      InitializedSearchIndex index,
      String operator,
      BsonDocument definitions,
      List<Integer> expectedIds)
      throws Exception {
    var stage =
        new BsonDocument(
            "facet",
            new BsonDocument("operator", BsonDocument.parse(operator))
                .append("facets", definitions));
    var parsed =
        SearchQuery.fromBson(
            stage,
            QueryOptimizationFlags.DEFAULT_OPTIONS,
            new SearchQueryParseOptions(false, true, true, true));
    var result = query(index, parsed);
    try (var hits = result.searchBatchProducer) {
      assertEquals(
          stage.toJson(),
          expectedIds.size(),
          result.metaResults.count().getTotalOrLower().longValue());
      assertEquals(
          expectedIds,
          getResults(1, hits).stream()
              .map(doc -> doc.getInt32("_id").getValue())
              .sorted()
              .toList());
      return result.metaResults.applyAggregationLimit().toBson().getDocument("facet");
    }
  }

  @Test
  public void emptyProjectionCountsOnlyDocumentsInTheRequestedScope() throws Exception {
    var definition =
        MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION
            .getIndexDefinition()
            .toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{v:{type:'number'},items:{type:'embeddedDocuments',storedSource:true,
                    fields:{units:{type:'number'},tag:{type:'token'}}}}}
            """));
    definition.put("indexFeatureVersion", new BsonInt32(4));
    definition.put("storedSource", BsonBoolean.TRUE);
    var flags =
        FeatureFlags.withDefaults().enable(Feature.NEW_EMBEDDED_SEARCH_CAPABILITIES).build();
    for (int partitions : List.of(1, 2)) {
      definition.put("numPartitions", new BsonInt32(partitions));
      try (var index =
          createSearchIndex(
              IndexGeneration.mockDefinitionGeneration(SearchIndexDefinition.fromBson(definition)),
              this.concurrentSearchExecutor,
              flags)) {
        for (String row :
            List.of(
                "{_id:1,v:1,items:[{units:1},{units:1}]}",
                "{_id:2,items:[{tag:'missing'}]}",
                "{_id:3}")) {
          var document = BsonUtils.documentToRaw(BsonDocument.parse(row));
          index
              .getWriter()
              .updateIndex(
                  DocumentEvent.createInsert(
                      DocumentMetadata.fromOriginalDocument(Optional.of(document)), document));
        }
        index.getReader().refresh();
        for (boolean child : List.of(false, true)) {
          String path = child ? "items.units" : "v";
          var definitionForPath =
              BsonDocument.parse("{type:'number',path:'%s',boundaries:[0,2]}".formatted(path));
          var bins = definitionForPath.clone().append("default", new BsonString("outside"));
          var definitions = new BsonDocument("bins", bins).append("also", definitionForPath);
          for (boolean computed : List.of(false, true)) {
            String virtualPath = child ? "items.gate" : "gate";
            String selectedPath = computed ? virtualPath : path;
            for (String exclusions : List.of("'bins'", "['bins','also']")) {
              var predicate =
                  BsonDocument.parse(
                      "{equals:{path:'%s',value:-1,doesNotAffect:%s}}"
                          .formatted(selectedPath, exclusions));
              var stage =
                  new BsonDocument(
                      "facet",
                      new BsonDocument("operator", predicate).append("facets", definitions));
              if (computed) {
                stage.put(
                    "computedFields", new BsonDocument(virtualPath, new BsonString("$" + path)));
              }
              if (child) {
                stage.put("returnScope", BsonDocument.parse("{path:'items'}"));
                stage.put("returnStoredSource", BsonBoolean.TRUE);
              }
              var parsed =
                  SearchQuery.fromBson(
                      stage,
                      QueryOptimizationFlags.DEFAULT_OPTIONS,
                      new SearchQueryParseOptions(false, false, true, true));
              var result = query(index, parsed);
              try (var hits = result.searchBatchProducer) {
                assertEquals(0L, result.metaResults.count().getTotalOrLower().longValue());
                var buckets = result.metaResults.facet().orElseThrow().get("bins").buckets();
                assertEquals(stage.toJson(), child ? 2L : 1L, buckets.getFirst().getCount());
                assertEquals(new BsonString("outside"), buckets.getLast().getId());
                assertEquals(child ? 1L : 2L, buckets.getLast().getCount());
              }
            }
          }
        }
      }
    }
  }

  @Test
  public void aggregationGroupsUseTheReturnedChildColumns() throws Exception {
    SearchAggregationBootstrap.installRegistry();
    var definition =
        MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION
            .getIndexDefinition()
            .toBson();
    var children = BsonDocument.parse("{units:{type:'number'},tag:{type:'token'}}");
    var embedded =
        new BsonDocument("type", new BsonString("embeddedDocuments"))
            .append("storedSource", BsonBoolean.TRUE)
            .append("fields", children);
    var root = new BsonDocument("type", new BsonString("document")).append("fields", children);
    definition.put("indexFeatureVersion", new BsonInt32(4));
    definition.put("storedSource", BsonBoolean.TRUE);
    var flags =
        FeatureFlags.withDefaults()
            .enable(Feature.NEW_EMBEDDED_SEARCH_CAPABILITIES)
            .enable(Feature.FACETING_OVER_TOKEN_FIELDS)
            .enable(Feature.SEARCH_AGGREGATION)
            .build();
    for (var mapping : List.of(embedded, new BsonArray(List.of(embedded, root)))) {
      definition.put("mappings", new BsonDocument("fields", new BsonDocument("items", mapping)));
      for (int partitions : List.of(1, 2)) {
        definition.put("numPartitions", new BsonInt32(partitions));
        try (var index =
            createSearchIndex(
                IndexGeneration.mockDefinitionGeneration(
                    SearchIndexDefinition.fromBson(definition)),
                this.concurrentSearchExecutor,
                flags)) {
          for (String row :
              List.of(
                  "{_id:1,items:[{units:1,tag:'a'},{units:4,tag:'b'}]}",
                  "{_id:2,items:[{units:1,tag:'a'}]}",
                  "{_id:3,items:[{units:4,tag:'b'},{units:4,tag:'b'}]}")) {
            var document = BsonUtils.documentToRaw(BsonDocument.parse(row));
            index
                .getWriter()
                .updateIndex(
                    DocumentEvent.createInsert(
                        DocumentMetadata.fromOriginalDocument(Optional.of(document)), document));
          }
          index.getReader().refresh();
          for (boolean computed : List.of(false, true)) {
            var stage =
                BsonDocument.parse(
                    """
                    {returnScope:{path:'items'},returnStoredSource:true,count:{type:'total'},
                     facet:{operator:{range:{path:'%s',gte:1}},facets:{
                       bins:{type:'number',path:'items.units',boundaries:[0,2,6]},
                       tags:{type:'string',path:'items.tag',aggregations:{n:{type:'count'}}}}}}
                    """
                        .formatted(computed ? "items.identity" : "items.units"));
            if (computed) {
              stage.put("computedFields", BsonDocument.parse("{'items.identity':'$items.units'}"));
            }
            var parsed =
                SearchQuery.fromBson(
                    stage,
                    QueryOptimizationFlags.DEFAULT_OPTIONS,
                    new SearchQueryParseOptions(false, true, true, true));
            var result = query(index, parsed);
            try (var hits = result.searchBatchProducer) {
              assertEquals(5L, result.metaResults.count().getTotal().orElseThrow().longValue());
              var groups =
                  result.metaResults.aggregation().orElseThrow().toStandaloneBson().asDocument();
              var bins = groups.getDocument("bins").getArray("buckets");
              assertEquals(
                  List.of(2L, 3L),
                  bins.stream()
                      .map(value -> value.asDocument().getNumber("count").longValue())
                      .toList());
              var tags = groups.getDocument("tags").getArray("buckets");
              assertEquals(
                  List.of("b", "a"),
                  tags.stream()
                      .map(value -> value.asDocument().getString("_id").getValue())
                      .toList());
              assertEquals(
                  List.of(3L, 2L),
                  tags.stream()
                      .map(value -> value.asDocument().getNumber("n").longValue())
                      .toList());
              assertEquals(5, getResults(1, hits).size());
            }
          }
        }
      }
    }
  }

  @Test
  public void aggregationSiblingHonorsTheNumericMappingAndTheDrillSidewaysGate() throws Exception {
    SearchAggregationBootstrap.installRegistry();
    var definition =
        MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION
            .getIndexDefinition()
            .toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{v:[{type:'numberFacet',representation:'double'},{type:'number',representation:'int64'}],
            legacy:{type:'stringFacet'}, dual:[{type:'stringFacet'},{type:'token'}],
            normalized:[{type:'stringFacet'},{type:'token',normalizer:'lowercase'}]}}
            """));
    var flags =
        FeatureFlags.withDefaults()
            .enable(Feature.FACETING_OVER_TOKEN_FIELDS)
            .enable(Feature.SEARCH_AGGREGATION)
            .build();
    for (int partitions : List.of(1, 2)) {
      definition.put("numPartitions", new BsonInt32(partitions));
      try (var index =
          createSearchIndex(
              IndexGeneration.mockDefinitionGeneration(SearchIndexDefinition.fromBson(definition)),
              this.concurrentSearchExecutor,
              flags)) {
        for (String row :
            List.of(
                "{_id:1,v:1.2,legacy:'A',dual:'A',normalized:'Apple'}",
                "{_id:2,v:1.7,legacy:'B',dual:'B',normalized:'apple'}",
                "{_id:3,v:2.2,legacy:'C',dual:'C',normalized:'Apple'}")) {
          var document = BsonUtils.documentToRaw(BsonDocument.parse(row));
          index
              .getWriter()
              .updateIndex(
                  DocumentEvent.createInsert(
                      DocumentMetadata.fromOriginalDocument(Optional.of(document)), document));
        }
        index.getReader().refresh();
        var stage =
            BsonDocument.parse(
                """
                {facet:{operator:{exists:{path:'v'}},facets:{
                  bins:{type:'number',path:'v',boundaries:[0,1.5,4]},
                  other:{type:'number',path:'v',boundaries:[0,4],aggregations:{n:{type:'count'}}}}}}
                """);
        var options = new SearchQueryParseOptions(false, true, true, true);
        var result =
            query(
                index,
                SearchQuery.fromBson(stage, QueryOptimizationFlags.DEFAULT_OPTIONS, options));
        try (var hits = result.searchBatchProducer) {
          var bins =
              result
                  .metaResults
                  .aggregation()
                  .orElseThrow()
                  .toStandaloneBson()
                  .asDocument()
                  .getDocument("bins")
                  .getArray("buckets");
          assertEquals(
              List.of(1L, 2L),
              bins.stream()
                  .map(value -> value.asDocument().getNumber("count").longValue())
                  .toList());
        }
        var plain =
            BsonDocument.parse(
                "{facet:{operator:{exists:{path:'v'}},facets:{tags:{type:'string',path:'normalized'}}}}");
        var ordinary =
            query(
                index,
                SearchQuery.fromBson(plain, QueryOptimizationFlags.DEFAULT_OPTIONS, options));
        try (var hits = ordinary.searchBatchProducer) {
          var buckets = ordinary.metaResults.facet().orElseThrow().get("tags").buckets();
          assertEquals(2, buckets.size());
          assertStringBucket(buckets, 0, "Apple", 2);
          assertStringBucket(buckets, 1, "apple", 1);
        }
        for (String path : List.of("normalized", "dual", "legacy", "unmapped")) {
          for (String countFacet : List.of("bins", "other")) {
            var unsupported = stage.clone();
            var facets = unsupported.getDocument("facet").getDocument("facets");
            facets.put("bins", BsonDocument.parse("{type:'string',path:'%s'}".formatted(path)));
            var metrics = facets.getDocument("other").remove("aggregations");
            facets.getDocument(countFacet).put("aggregations", metrics);
            var failure =
                Assert.assertThrows(
                    InvalidQueryException.class,
                    () ->
                        query(
                            index,
                            SearchQuery.fromBson(
                                unsupported, QueryOptimizationFlags.DEFAULT_OPTIONS, options)));
            if (path.equals("unmapped")) {
              assertTrue(failure.getMessage(), failure.getMessage().contains("not indexed"));
            } else {
              assertEquals(
                  "Cannot aggregate on field \""
                      + path
                      + "\" because aggregation does not support"
                      + " legacy stringFacet labels. A stringFacet mapping takes precedence over a"
                      + " token mapping on the same path.",
                  failure.getMessage());
            }
          }
        }
        stage
            .getDocument("facet")
            .put(
                "operator", BsonDocument.parse("{equals:{path:'v',value:1,doesNotAffect:'bins'}}"));
        var gated = SearchQuery.fromBson(stage, QueryOptimizationFlags.DEFAULT_OPTIONS, options);
        this.facetRegistry.updateDynamicFeatureFlags(
            List.of(enabledFlag(DynamicFeatureFlags.DRILL_SIDEWAYS_FACETING)));
        var failure = Assert.assertThrows(InvalidQueryException.class, () -> query(index, gated));
        assertTrue(failure.getMessage(), failure.getMessage().contains("doesNotAffect"));
        this.facetRegistry.updateDynamicFeatureFlags(List.of());
        var unchanged = query(index, gated);
        try (var hits = unchanged.searchBatchProducer) {
          assertEquals(2L, unchanged.metaResults.count().getTotalOrLower().longValue());
        }
      }
    }
  }

  @Test
  public void genericFacetOpeningAndOneHitRefillsUseTheirOwnPredicates() throws Exception {
    for (int id = 0; id < 8; id++) {
      addDocument(
          new BsonDocument("_id", new BsonInt32(id))
              .append("v", new BsonInt32(id % 2))
              .append("position", new BsonInt32(id)));
    }
    var stage =
        BsonDocument.parse(
            """
            {computedFields:{gate:1},sort:{position:-1},count:{type:'total'},
             facet:{operator:{compound:{filter:[{equals:{path:'v',value:1,doesNotAffect:'bins'}},{equals:{path:'gate',value:1}}]}},
                    facets:{bins:{type:'number',path:'v',boundaries:[0,1,2]}}}}
            """);
    var parsed =
        SearchQuery.fromBson(
            stage,
            QueryOptimizationFlags.DEFAULT_OPTIONS,
            new SearchQueryParseOptions(false, false, true, true));
    for (var index : List.of(this.searchIndexNoPartition, this.searchIndexWithPartitions)) {
      index.getReader().refresh();
      var result =
          index
              .getReader()
              .query(
                  parsed,
                  QueryCursorOptions.empty(),
                  new ConstantBatchSizeStrategy(1),
                  QueryOptimizationFlags.DEFAULT_OPTIONS);
      try (var hits = result.searchBatchProducer) {
        assertEquals(4L, result.metaResults.count().getTotal().orElseThrow().longValue());
        assertEquals(
            List.of(4L, 4L),
            result.metaResults.facet().orElseThrow().get("bins").buckets().stream()
                .map(FacetBucket::getCount)
                .toList());
        assertEquals(
            List.of(7, 5, 3, 1),
            getResults(1, hits).stream().map(doc -> doc.getInt32("_id").getValue()).toList());
      }
    }
  }

  @Test
  public void query_outputAliasAndEmptyCompoundExclusions_preserveSelectedHitsAndFacetCounts()
      throws Exception {
    for (String row : List.of("{_id:1,v:1}", "{_id:2,v:2}", "{_id:3,v:[1,2]}", "{_id:4}")) {
      addDocument(BsonDocument.parse(row));
    }
    var stage =
        BsonDocument.parse(
            """
            {computedFields:{gate:1}, sort:{_id:1}, count:{type:'total'},
             facet:{operator:{compound:{doesNotAffect:[], filter:[
               {compound:{doesNotAffect:[],filter:[{compound:{doesNotAffect:'f',
                 filter:[{equals:{path:'v',value:1}}]}}]}},
               {range:{path:'_id',gte:1}},
               {equals:{path:'gate',value:1}}],
               must:[{equals:{path:'v',value:2,score:{constant:{value:7}},doesNotAffect:'f'}}]}},
             facets:{f:{type:'number',path:'v',boundaries:[0,2,5],default:'outside'},
                     alias:{type:'number',path:'v',boundaries:[0,2,5],default:'outside'},
                     positions:{type:'number',path:'_id',boundaries:[0,5]}}}}
            """);
    var parsed =
        SearchQuery.fromBson(
            stage,
            QueryOptimizationFlags.DEFAULT_OPTIONS,
            new SearchQueryParseOptions(false, false, true, true));

    for (var index : List.of(this.searchIndexNoPartition, this.searchIndexWithPartitions)) {
      index.getReader().refresh();
      var result =
          index
              .getReader()
              .query(
                  parsed,
                  new QueryCursorOptions(Optional.empty(), Optional.empty(), true),
                  new ConstantBatchSizeStrategy(1),
                  QueryOptimizationFlags.DEFAULT_OPTIONS);
      try (var hits = result.searchBatchProducer) {
        assertEquals(3L, result.metaResults.count().getTotal().orElseThrow().longValue());
        var facets = result.metaResults.facet().orElseThrow();
        assertEquals(3L, facets.get("positions").buckets().getFirst().getCount());
        assertEquals(
            List.of(2L, 2L, 1L),
            facets.get("f").buckets().stream().map(FacetBucket::getCount).toList());
        assertEquals(
            4L,
            facets.get("alias").buckets().stream()
                .filter(b -> b.getId().isNumber())
                .mapToLong(FacetBucket::getCount)
                .sum());
        var documents = getResults(1, hits);
        assertEquals(
            List.of(1, 2, 3),
            documents.stream().map(doc -> doc.getInt32("_id").getValue()).toList());
        assertEquals(
            List.of(0.0, 7.0, 7.0),
            documents.stream().map(doc -> doc.getDouble("$searchScore").getValue()).toList());
        for (String tokenField : List.of("searchAfter", "searchBefore")) {
          boolean forward = tokenField.equals("searchAfter");
          var page = stage.clone();
          page.put(
              tokenField,
              (forward ? documents.getFirst() : documents.getLast())
                  .getString("$searchSequenceToken"));
          var nextQuery =
              SearchQuery.fromBson(
                  page,
                  QueryOptimizationFlags.DEFAULT_OPTIONS,
                  new SearchQueryParseOptions(false, false, true, true));
          var next =
              index
                  .getReader()
                  .query(
                      nextQuery,
                      QueryCursorOptions.empty(),
                      new ConstantBatchSizeStrategy(1),
                      QueryOptimizationFlags.DEFAULT_OPTIONS);
          try (var pageHits = next.searchBatchProducer) {
            assertEquals(
                forward ? List.of(2, 3) : List.of(2, 1),
                getResults(1, pageHits).stream()
                    .map(doc -> doc.getInt32("_id").getValue())
                    .toList());
          }
        }
        var meta =
            index
                .getReader()
                .query(
                    parsed,
                    QueryCursorOptions.empty(),
                    new ConstantBatchSizeStrategy(1),
                    new QueryOptimizationFlags(true));
        try (var omitted = meta.searchBatchProducer) {
          assertEquals(result.metaResults.count(), meta.metaResults.count());
          assertEquals(result.metaResults.facet(), meta.metaResults.facet());
        }
      }
    }
  }

  @Test
  public void facetProjectionKeepsUnrelatedFiltersAndMixedPathCompounds() throws Exception {
    for (String row : List.of("{_id:1,v:1}", "{_id:2,v:2}", "{_id:3,v:[1,2]}", "{_id:4}")) {
      addDocument(BsonDocument.parse(row));
    }
    for (boolean mixed : List.of(false, true)) {
      for (boolean reordered : List.of(false, true)) {
        var stage =
            BsonDocument.parse(
                """
                {computedFields:{g:1},count:{type:'total'}, facet:{operator:{compound:{filter:[],
                should:[{equals:{path:'_id',value:99,doesNotAffect:'p'}}]}},
                facets:{f:{type:'number',path:'v',boundaries:[0,2,5],default:'outside'},
                        p:{type:'number',path:'_id',boundaries:[0,5]}}}}
                """);
        var selected =
            BsonDocument.parse(
                "{compound:{doesNotAffect:'f',filter:[{equals:{path:'v',value:1}}]}}");
        if (mixed) {
          selected
              .getDocument("compound")
              .getArray("filter")
              .add(BsonDocument.parse("{equals:{path:'_id',value:1}}"));
        }
        var residual = BsonDocument.parse("{range:{path:'_id',gte:1}}");
        var filters =
            stage
                .getDocument("facet")
                .getDocument("operator")
                .getDocument("compound")
                .getArray("filter");
        filters.addAll(reordered ? List.of(selected, residual) : List.of(residual, selected));
        filters.add(BsonDocument.parse("{equals:{path:'g',value:1}}"));
        var parsed =
            SearchQuery.fromBson(
                stage,
                QueryOptimizationFlags.DEFAULT_OPTIONS,
                new SearchQueryParseOptions(false, false, true, true));
        for (var index : List.of(this.searchIndexNoPartition, this.searchIndexWithPartitions)) {
          index.getReader().refresh();
          var result = query(index, parsed);
          try (var hits = result.searchBatchProducer) {
            assertEquals(
                mixed ? 1L : 2L, result.metaResults.count().getTotal().orElseThrow().longValue());
            var buckets = result.metaResults.facet().orElseThrow().get("f").buckets();
            assertEquals(mixed ? 1L : 2L, buckets.getFirst().getCount());
            assertEquals(
                mixed ? 0L : 2L,
                buckets.stream()
                    .filter(b -> b.getId().equals(new BsonInt32(2)))
                    .mapToLong(FacetBucket::getCount)
                    .sum());
            assertEquals(
                mixed ? 0L : 1L,
                buckets.stream()
                    .filter(b -> b.getId().equals(new BsonString("outside")))
                    .mapToLong(FacetBucket::getCount)
                    .sum());
          }
        }
      }
    }
  }

  @Test
  public void annotatedFacetCompoundWithAProhibitionRemainsRequired() throws Exception {
    for (String row : List.of("{_id:-2,v:1}", "{_id:-1,v:2}", "{_id:1,v:3}", "{_id:2}")) {
      addDocument(BsonDocument.parse(row));
    }
    String prohibited = "mustNot:[{equals:{path:'v',value:1}}]";
    String mixed = "filter:[{exists:{path:'v'}}]," + prohibited;
    record Selection(String clauses, List<Integer> expectedIds) {}
    var selections =
        List.of(
            new Selection("filter:[{equals:{path:'v',value:3}}]", List.of(-1, 1)),
            new Selection(prohibited, List.of(-1)),
            new Selection(mixed, List.of(-1)),
            new Selection("must:[{compound:{" + mixed + "}}]", List.of(-1)),
            new Selection(
                "should:[{compound:{" + prohibited + "}}],minimumShouldMatch:1", List.of(-1)));
    for (var index : List.of(this.searchIndexNoPartition, this.searchIndexWithPartitions)) {
      index.getReader().refresh();
      for (var selection : selections) {
        for (boolean computed : List.of(false, true)) {
          var stage =
              BsonDocument.parse(
                  """
                  {count:{type:'total'},facet:{operator:{compound:{filter:[
                     {range:{path:'%s',gte:-4}},
                     {equals:{path:'v',value:2,doesNotAffect:'f'}},
                     {compound:{doesNotAffect:'f',%s}}]}},facets:{
                     f:{type:'number',path:'v',boundaries:[0,4],default:'missing'},
                     ids:{type:'number',path:'_id',boundaries:[-4,4]}}}}
                  """
                      .formatted(computed ? "gate" : "_id", selection.clauses()));
          if (computed) {
            stage.put("computedFields", BsonDocument.parse("{gate:1}"));
          }
          var parsed =
              SearchQuery.fromBson(
                  stage,
                  QueryOptimizationFlags.DEFAULT_OPTIONS,
                  new SearchQueryParseOptions(false, false, true, true));
          var result = query(index, parsed);
          try (var hits = result.searchBatchProducer) {
            assertEquals(
                stage.toJson(),
                selection.expectedIds(),
                getResults(1, hits).stream()
                    .map(doc -> doc.getInt32("_id").getValue())
                    .sorted()
                    .toList());
            assertEquals(
                selection.expectedIds().size(),
                result.metaResults.count().getTotal().orElseThrow().longValue());
            var facets = result.metaResults.facet().orElseThrow();
            assertEquals(
                selection.expectedIds().size(), facets.get("ids").buckets().getFirst().getCount());
            if (computed) {
              assertEquals(
                  List.of(3L, 1L),
                  facets.get("f").buckets().stream().map(FacetBucket::getCount).toList());
            }
          }
        }
      }
    }
  }

  @Test
  public void independentSelectionsOnTheSamePathKeepTheirOwnExemptions() throws Exception {
    for (String row : List.of("{_id:1,v:1}", "{_id:2,v:2}", "{_id:3,v:[1,2]}", "{_id:4}")) {
      addDocument(BsonDocument.parse(row));
    }
    for (String exclusions : List.of("['a','b','a']", "['b','a']")) {
      var stage =
          BsonDocument.parse(
              """
              {computedFields:{gate:1},count:{type:'total'},facet:{operator:{compound:{filter:[
                {compound:{doesNotAffect:%s, filter:[{exists:{path:'v'}}]}},
                {compound:{doesNotAffect:['b','c'], mustNot:[{exists:{path:'v'}}]}},
                {equals:{path:'gate',value:1}}]}},facets:{
                  a:{type:'number',path:'v',boundaries:[0,3],default:'outside'},
                  b:{type:'number',path:'v',boundaries:[0,3],default:'outside'},
                  c:{type:'number',path:'v',boundaries:[0,3],default:'outside'}}}}
              """
                  .formatted(exclusions));
      var parsed =
          SearchQuery.fromBson(
              stage,
              QueryOptimizationFlags.DEFAULT_OPTIONS,
              new SearchQueryParseOptions(false, false, true, true));
      for (var index : List.of(this.searchIndexNoPartition, this.searchIndexWithPartitions)) {
        index.getReader().refresh();
        var result = query(index, parsed);
        try (var hits = result.searchBatchProducer) {
          assertEquals(0L, result.metaResults.count().getTotal().orElseThrow().longValue());
          assertTrue(getResults(1, hits).isEmpty());
          var facets = result.metaResults.facet().orElseThrow();
          for (var name : List.of("a", "b", "c")) {
            var buckets = facets.get(name).buckets();
            assertEquals(
                name.equals("a") ? 0L : 3L,
                buckets.stream()
                    .filter(bucket -> bucket.getId().isNumber())
                    .mapToLong(FacetBucket::getCount)
                    .sum());
            assertEquals(
                name.equals("c") ? 0L : 1L,
                buckets.stream()
                    .filter(bucket -> bucket.getId().equals(new BsonString("outside")))
                    .mapToLong(FacetBucket::getCount)
                    .sum());
          }
        }
      }
    }
  }

  @Test
  public void multiSelectKeepsResidualsFacetCountsAndSortedRefills() throws Exception {
    for (int id = 0; id < 8; id++) {
      addDocument(BsonDocument.parse("{_id:%d,v:%d,position:%d}".formatted(id, id % 3, id)));
    }
    var stage =
        BsonDocument.parse(
            """
            {computedFields:{gate:1},sort:{position:-1},scoreDetails:true,count:{type:'total'},
             facet:{operator:{compound:{filter:[
               {compound:{filter:[{equals:{path:'v',value:1,doesNotAffect:'bins'}}]}},
               {equals:{path:'gate',value:1}},{compound:{should:[{range:{path:'position',gte:2}},{range:{path:'position',lte:6}}],
                          minimumShouldMatch:2}}],must:[{equals:{path:'v',value:2,score:{constant:{value:7}},doesNotAffect:'bins'}}]}},
               facets:{bins:{type:'number',path:'v',boundaries:[0,1,2,3]},
                       positions:{type:'number',path:'position',boundaries:[0,8]}}}}
            """);
    var parsed =
        SearchQuery.fromBson(
            stage,
            QueryOptimizationFlags.DEFAULT_OPTIONS,
            new SearchQueryParseOptions(false, false, true, true));
    for (var index : List.of(this.searchIndexNoPartition, this.searchIndexWithPartitions)) {
      index.getReader().refresh();
      var result =
          index
              .getReader()
              .query(
                  parsed,
                  QueryCursorOptions.empty(),
                  new ConstantBatchSizeStrategy(1),
                  QueryOptimizationFlags.DEFAULT_OPTIONS);
      try (var hits = result.searchBatchProducer) {
        assertEquals(3L, result.metaResults.count().getTotal().orElseThrow().longValue());
        var facets = result.metaResults.facet().orElseThrow();
        assertEquals(3L, facets.get("positions").buckets().getFirst().getCount());
        assertEquals(
            List.of(2L, 1L, 2L),
            facets.get("bins").buckets().stream().map(FacetBucket::getCount).toList());
        var documents = getResults(1, hits);
        assertEquals(
            List.of(7.0, 0.0, 7.0),
            documents.stream().map(doc -> doc.getDouble("$searchScore").getValue()).toList());
        assertTrue(documents.stream().allMatch(doc -> doc.containsKey("$searchScoreDetails")));
        assertEquals(
            List.of(5, 4, 2),
            documents.stream().map(doc -> doc.getInt32("_id").getValue()).toList());
      }
    }
  }

  @Test
  public void query_tokenGatedMultiSelect_keepsDetailsOnSortedHitsAcrossRefills() throws Exception {
    var stage =
        BsonDocument.parse(
            """
            {computedFields:{domestic:{$eq:['$country','US']},gate:{$cond:['$domestic',1,0]}},
             sort:{position:1},scoreDetails:true,highlight:{path:'label'},count:{type:'total'},
             facet:{operator:{compound:{filter:[
               {equals:{path:'v',value:1,doesNotAffect:'bins'}},
               {equals:{path:'gate',value:1}}],must:[
               {text:{path:'label',query:'offer',score:{constant:{value:1}}}},
               {equals:{path:'v',value:2,score:{constant:{value:7}},doesNotAffect:'bins'}}]}},
               facets:{bins:{type:'number',path:'v',boundaries:[0,1,2,3]},
                       positions:{type:'number',path:'position',boundaries:[0,4,8]}}}}
            """);
    var definition = MOCK_DYNAMIC_MULTI_FACET_DEFINITION_GENERATION.getIndexDefinition().toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            "{dynamic:true,fields:{country:{type:'token',normalizer:'lowercase'}}}"));

    checkTokenFacetRefills(definition, stage, 1);
    checkTokenFacetRefills(definition, stage, 2);
  }

  private void checkTokenFacetRefills(BsonDocument definition, BsonDocument stage, int partitions)
      throws Exception {
    definition.put("numPartitions", new BsonInt32(partitions));
    try (var index =
        createSearchIndex(
            IndexGeneration.mockDefinitionGeneration(SearchIndexDefinition.fromBson(definition)),
            this.concurrentSearchExecutor,
            FEATURE_FLAGS)) {
      // Write odd positions first, then even positions. Each four-hit page crosses the two
      // leaves out of doc order. With two partitions, the tie at each position spans both.
      var ids = List.of(0, 3, 1, 5, 2, 6, 4, 7, 8, 9, 10, 11, 12, 13, 14, 16);
      addTokenFacetRows(index, ids, List.of(1, 3, 5, 7), 2);
      index.getReader().refresh();
      addTokenFacetRows(index, ids, List.of(0, 2, 4, 6), 1);
      addDocumentToIndex(
          BsonDocument.parse("{_id:15,v:1,position:1,country:'CA',label:'offer 15'}"), index);
      addDocumentToIndex(
          BsonDocument.parse("{_id:18,v:0,position:1,country:'US',label:'offer 18'}"), index);
      index.getReader().refresh();
      var oneHitPages = sortedPage(index, stage);
      var query =
          SearchQuery.fromBson(
              stage,
              QueryOptimizationFlags.DEFAULT_OPTIONS,
              new SearchQueryParseOptions(false, false, true, true));

      var result =
          index
              .getReader()
              .query(
                  query,
                  new QueryCursorOptions(Optional.empty(), Optional.empty(), true),
                  new ConstantBatchSizeStrategy(4),
                  QueryOptimizationFlags.DEFAULT_OPTIONS);

      try (var hits = result.searchBatchProducer) {
        assertEquals(16L, result.metaResults.count().getTotal().orElseThrow().longValue());
        var facets = result.metaResults.facet().orElseThrow();
        assertEquals(
            List.of(1L, 8L, 8L),
            facets.get("bins").buckets().stream().map(FacetBucket::getCount).toList());
        assertEquals(
            List.of(8L, 8L),
            facets.get("positions").buckets().stream().map(FacetBucket::getCount).toList());
        var documents = getResults(4, hits);
        assertEquals(ids, documents.stream().map(doc -> doc.getInt32("_id").getValue()).toList());
        assertEquals(oneHitPages, documents);
        for (int i = 0; i < documents.size(); i++) {
          var doc = documents.get(i);
          var token = SequenceToken.of(doc.getString("$searchSequenceToken").getValue());
          assertEquals(doc.get("_id"), token.id().orElseThrow());
          assertEquals(i / 2, doc.getDocument("$searchSortValues").getNumber("_0").intValue());
          double expected = (i / 2) % 2 == 0 ? 1 : 8;
          assertEquals(expected, doc.getDouble("$searchScore").getValue(), 0);
          var details = doc.getDocument("$searchScoreDetails");
          assertEquals(expected, details.getDouble("value").getValue(), 0);
          Truth.assertThat(details.getArray("details")).isNotEmpty();
          var highlight = doc.getArray("$searchHighlights").getFirst().asDocument();
          assertEquals(
              "offer " + ids.get(i),
              highlight.getArray("texts").stream()
                  .map(text -> text.asDocument().getString("value").getValue())
                  .collect(Collectors.joining()));
        }
      }
    }
  }

  private void addTokenFacetRows(
      InitializedSearchIndex index, List<Integer> ids, List<Integer> positions, int value)
      throws Exception {
    for (int position : positions) {
      for (int part = 0; part < 2; part++) {
        int id = ids.get(2 * position + part);
        var encoded = LuceneDocumentIdEncoder.encodeDocumentId(new BsonInt32(id));
        assertEquals(part, MultiLuceneIndexWriter.getIndexPartitionId(new BytesRef(encoded), 2));
        addDocumentToIndex(
            BsonDocument.parse(
                "{_id:%d,v:%d,position:%d,country:'us',label:'offer %d'}"
                    .formatted(id, value, position, id)),
            index);
      }
    }
  }

  @Test
  public void multiSelectInsideShouldOrMustNotKeepsItsOwnConjunction() throws Exception {
    for (String row : List.of("{_id:0,v:1}", "{_id:1,v:2}", "{_id:2,v:[1,2]}", "{_id:3}")) {
      addDocument(BsonDocument.parse(row));
    }
    for (String occurrence : List.of("mustNot", "should")) {
      var stage =
          BsonDocument.parse(
              """
              {computedFields:{gate:1},sort:{_id:1},count:{type:'total'},
               facet:{operator:{compound:{filter:[{equals:{path:'gate',value:1}}],
                 %s:[{compound:{filter:[{equals:{path:'v',value:1,doesNotAffect:'bins'}},
                                        {equals:{path:'v',value:2,doesNotAffect:'bins'}}]}}]%s}},
                 facets:{bins:{type:'number',path:'v',boundaries:[0,3],default:'missing'},
                         ids:{type:'number',path:'_id',boundaries:[0,4]}}}}
              """
                  .formatted(
                      occurrence, occurrence.equals("should") ? ", minimumShouldMatch:1" : ""));
      var parsed =
          SearchQuery.fromBson(
              stage,
              QueryOptimizationFlags.DEFAULT_OPTIONS,
              new SearchQueryParseOptions(false, false, true, true));
      var expected = occurrence.equals("should") ? List.of(2) : List.of(0, 1, 3);
      for (var index : List.of(this.searchIndexNoPartition, this.searchIndexWithPartitions)) {
        index.getReader().refresh();
        var result = query(index, parsed);
        try (var hits = result.searchBatchProducer) {
          assertEquals(
              expected,
              getResults(1, hits).stream().map(doc -> doc.getInt32("_id").getValue()).toList());
          var facets = result.metaResults.facet().orElseThrow();
          assertEquals(expected.size(), facets.get("ids").buckets().getFirst().getCount());
          assertEquals(
              List.of(3L, 1L),
              facets.get("bins").buckets().stream().map(FacetBucket::getCount).toList());
        }
      }
    }
  }

  @Test
  public void distinctExclusionsKeepEachFacetPopulation() throws Exception {
    for (String row :
        List.of(
            "{_id:0,v:1,w:1,z:1}",
            "{_id:1,w:1,z:1}",
            "{_id:2,v:1,z:1}",
            "{_id:3,v:1,w:1}",
            "{_id:4}",
            "{_id:5,v:1,w:1,z:1}")) {
      addDocument(BsonDocument.parse(row));
    }
    var stage =
        BsonDocument.parse(
            """
            {computedFields:{gate:1},facet:{operator:{compound:{filter:[
              {equals:{path:'v',value:1,doesNotAffect:'fv'}},{equals:{path:'gate',value:1}}],must:[{equals:{path:'w',value:1,doesNotAffect:'fw'}},
              {equals:{path:'z',value:1,doesNotAffect:'fz'}}],should:[{range:{path:'_id',lte:3}}],minimumShouldMatch:1}},
              facets:{fv:{type:'number',path:'v',boundaries:[0,2],default:'missing'},
                      fw:{type:'number',path:'w',boundaries:[0,2],default:'missing'},
                      fz:{type:'number',path:'z',boundaries:[0,2],default:'missing'},
                      ids:{type:'number',path:'_id',boundaries:[0,5]}}}}
            """);
    var parsed =
        SearchQuery.fromBson(
            stage,
            QueryOptimizationFlags.DEFAULT_OPTIONS,
            new SearchQueryParseOptions(false, false, true, true));
    for (var index : List.of(this.searchIndexNoPartition, this.searchIndexWithPartitions)) {
      index.getReader().refresh();
      for (boolean omit : List.of(false, true)) {
        var result =
            index
                .getReader()
                .query(
                    parsed,
                    QueryCursorOptions.empty(),
                    new ConstantBatchSizeStrategy(1),
                    new QueryOptimizationFlags(omit));
        try (var hits = result.searchBatchProducer) {
          assertEquals(1L, result.metaResults.count().getTotalOrLower().longValue());
          var facets = result.metaResults.facet().orElseThrow();
          assertEquals(1L, facets.get("ids").buckets().getFirst().getCount());
          for (String name : List.of("fv", "fw", "fz")) {
            assertEquals(
                List.of(1L, 1L),
                facets.get(name).buckets().stream().map(FacetBucket::getCount).toList());
          }
        }
      }
    }
  }

  @Test
  public void registryRefreshBetweenPartitionsAffectsOnlyTheNextOpening() throws Exception {
    var specification =
        BsonDocument.parse(
            """
            {facet:{operator:{equals:{path:'v',value:-1,doesNotAffect:'bins'}},
            facets:{bins:{type:'number',path:'v',boundaries:[0,2]}}}}
            """);
    for (int id = 0; id < 30; id++) {
      addDocument(BsonDocument.parse("{_id:" + id + ", v:1}"));
    }
    this.searchIndexWithPartitions.getReader().refresh();
    var underlying =
        (MultiLuceneSearchIndexReader)
            ((MeteredSearchIndexReader) this.searchIndexWithPartitions.getReader()).unwrap();
    for (boolean concurrent : List.of(false, true)) {
      specification.put("concurrent", BsonBoolean.valueOf(concurrent));
      var query = (CollectorQuery) SearchQuery.fromBson(specification);
      var partitions = new ArrayList<>(getUnderlyingReaders(underlying));
      var first = spy(partitions.getFirst());
      partitions.set(0, first);
      var enabled = List.of(enabledFlag(DynamicFeatureFlags.DRILL_SIDEWAYS_FACETING));
      this.facetRegistry.updateDynamicFeatureFlags(enabled);
      var openings = new AtomicInteger();
      Mockito.doAnswer(
              call -> {
                var refreshed =
                    openings.incrementAndGet() % 2 == 0
                        ? enabled
                        : List.<DynamicFeatureFlagConfig>of();
                // On the serial path refresh between the first and second partitions. On the
                // concurrent
                // path refresh before the first reader opens, after the parent has dispatched the
                // work.
                if (concurrent) {
                  this.facetRegistry.updateDynamicFeatureFlags(refreshed);
                  return call.callRealMethod();
                }
                var result = call.callRealMethod();
                this.facetRegistry.updateDynamicFeatureFlags(refreshed);
                return result;
              })
          .when(first)
          .intermediateQuery(any(), any(), any(), any());
      var reader =
          new MultiLuceneSearchIndexReader(
              partitions, this.facetRegistry, Optional.of(this.concurrentSearchExecutor));
      var options = QueryCursorOptions.empty();
      for (int expected : List.of(30, 0, 30)) {
        var result =
            reader.query(
                query,
                options,
                BatchSizeStrategySelector.forQuery(query, options),
                QueryOptimizationFlags.DEFAULT_OPTIONS);
        try (var producer = result.searchBatchProducer) {
          assertEquals(0L, result.metaResults.count().getTotalOrLower().longValue());
          assertEquals(
              expected,
              result.metaResults.facet().orElseThrow().get("bins").buckets().getFirst().getCount());
        }
      }
    }
  }

  @Test
  public void groupedFacetExplainEmitsDistinctAuthoredPaths() throws Exception {
    addDocument(BsonDocument.parse("{_id:1,v:1}"));
    addDocument(BsonDocument.parse("{_id:2,v:2}"));
    this.searchIndexNoPartition.getReader().refresh();
    var stage =
        BsonDocument.parse(
            """
            {computedFields:{gate:1},facet:{operator:{compound:{must:[{compound:{
              filter:[{equals:{path:'v',value:1,doesNotAffect:'f'}},
                      {equals:{path:'v',value:2,doesNotAffect:'f'}},
                      {equals:{path:'gate',value:1}}],
              must:[{exists:{path:'v'}},{exists:{path:'v'}}]}}]}},
              facets:{f:{type:'number',path:'v',boundaries:[0,3]}}}}
            """);
    var parsed =
        SearchQuery.fromBson(
            stage,
            QueryOptimizationFlags.DEFAULT_OPTIONS,
            new SearchQueryParseOptions(false, false, true, true));
    try (var tracing =
        Explain.setup(Optional.of(Explain.Verbosity.EXECUTION_STATS), Optional.of(1))) {
      var result = query(this.searchIndexNoPartition, parsed);
      try (var hits = result.searchBatchProducer) {
        assertEquals(2L, result.metaResults.count().getTotalOrLower().longValue());
        String output = Explain.collect().orElseThrow().toBson().toJson();
        for (String path :
            List.of(
                "compound.must",
                "compound.must.compound.filter[0]",
                "compound.must.compound.filter[1]",
                "compound.must.compound.must[0]",
                "compound.must.compound.must[1]")) {
          assertTrue(path + " in " + output, output.contains("\"" + path + "\""));
        }
      }
    }
  }

  @Test
  public void testFacetExplain() throws Exception {
    @Var int id = 0;
    for (int i = 0; i < 1_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'foo'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }

    for (int i = 0; i < 1_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'bar'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }

    for (int i = 0; i < 1_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'baz'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }

    this.searchIndexWithPartitions.getReader().refresh();

    try (var unused =
        Explain.setup(
            Optional.of(Explain.Verbosity.EXECUTION_STATS),
            Optional.of(
                MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION
                    .getIndexDefinition()
                    .getNumPartitions()))) {

      intermediateQuery(this.searchIndexWithPartitions, COLLECTOR_QUERY_DEF);

      var explainResult = Explain.collect().get();
      assertTrue(explainResult.collectStats().isEmpty() && explainResult.query().isEmpty());
      assertTrue(explainResult.indexPartitionExplainInformation().isPresent());

      for (var info : explainResult.indexPartitionExplainInformation().get()) {
        assertTrue(info.collectStats().map(CollectorExplainInformation::facetStats).isPresent());
      }
    }
  }

  @Theory
  public void testDrillSidewaysGeneric_filterFieldToken(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    FieldDefinition filterFieldDefinition =
        FieldDefinitionBuilder.builder()
            .token(TokenFieldDefinitionBuilder.builder().build())
            .build();
    testDrillSidewaysGenericForStringType(queryType, filterFieldDefinition);
  }

  @Theory
  public void testDrillSidewaysGeneric_filterFieldTokenAndStringFacet(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    FieldDefinition filterFieldDefinition =
        FieldDefinitionBuilder.builder()
            .token(TokenFieldDefinitionBuilder.builder().build())
            .stringFacet(StringFacetFieldDefinitionBuilder.builder().build())
            .build();
    testDrillSidewaysGenericForStringType(queryType, filterFieldDefinition);
  }

  @Theory
  public void testDrillSidewaysGeneric_filterFieldNumber(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    FieldDefinition filterFieldDefinition =
        FieldDefinitionBuilder.builder()
            .number(NumericFieldDefinitionBuilder.builder().buildNumberField())
            .build();
    testDrillSidewaysGenericForNumericType(queryType, filterFieldDefinition);
  }

  @Theory
  public void testDrillSidewaysGeneric_filterFieldNumberAndNumberFacet(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    FieldDefinition filterFieldDefinition =
        FieldDefinitionBuilder.builder()
            .number(NumericFieldDefinitionBuilder.builder().buildNumberField())
            .numberFacet(NumericFieldDefinitionBuilder.builder().buildNumberFacetField())
            .build();
    testDrillSidewaysGenericForNumericType(queryType, filterFieldDefinition);
  }

  @Theory
  public void testDrillSidewaysGeneric_filterFieldDate(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    FieldDefinition filterFieldDefinition =
        FieldDefinitionBuilder.builder().date(DateFieldDefinitionBuilder.builder().build()).build();
    testDrillSidewaysGenericForDateType(queryType, filterFieldDefinition);
  }

  @Theory
  public void testDrillSidewaysGeneric_filterFieldDateAndDateFacet(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    FieldDefinition filterFieldDefinition =
        FieldDefinitionBuilder.builder()
            .date(DateFieldDefinitionBuilder.builder().build())
            .dateFacet(DateFacetFieldDefinitionBuilder.builder().build())
            .build();
    testDrillSidewaysGenericForDateType(queryType, filterFieldDefinition);
  }

  private void testDrillSidewaysGenericForStringType(
      QueryType queryType, FieldDefinition filterFieldDefinition) throws Exception {
    DocumentFieldDefinitionBuilder facetIndexMappingsDrillSideways =
        DocumentFieldDefinitionBuilder.builder()
            .field("f1", filterFieldDefinition)
            .field(
                "f2",
                FieldDefinitionBuilder.builder()
                    .token(TokenFieldDefinitionBuilder.builder().build())
                    .build())
            .field(
                "f3",
                FieldDefinitionBuilder.builder()
                    .stringFacet(StringFacetFieldDefinitionBuilder.builder().build())
                    .build());
    CompoundOperator compoundOperatorGenericDrillSideways =
        OperatorBuilder.compound()
            .should(EXISTS_OPERATOR)
            .must(
                OperatorBuilder.equals()
                    .path("f1")
                    .value("bar")
                    .doesNotAffect(List.of("facet2", "facet3"))
                    .build())
            .build();

    SearchIndexDefinitionGeneration partitionedIndexDefinitionGenerationDrillSideways =
        getSearchIndexDefinitionGeneration(facetIndexMappingsDrillSideways);

    CollectorQuery drillSidewaysCollectorQueryDef =
        CollectorQueryBuilder.builder()
            .collector(
                CollectorBuilder.facet()
                    .operator(compoundOperatorGenericDrillSideways)
                    .facetDefinitions(
                        Map.of(
                            "facet1", FacetDefinitionBuilder.string().path("f1").build(),
                            "facet2", FacetDefinitionBuilder.string().path("f2").build(),
                            "facet3", FacetDefinitionBuilder.string().path("f3").build()))
                    .withDrillSideways()
                    .build())
            .index(partitionedIndexDefinitionGenerationDrillSideways.getIndexDefinition().getName())
            .returnStoredSource(false)
            .build();

    setupIndexWithPartitions(partitionedIndexDefinitionGenerationDrillSideways);
    @Var int numDocs = 0;
    for (int i = 0; i < 1_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(
              String.format(
                  "{_id: %d, field1: 'mongo_%d', f: 'foo', f1: 'foo', f2: 'foo', f3: 'foo'}",
                  numDocs, numDocs));
      addDocument(bsonDocument);
      numDocs += 1;
    }
    for (int i = 0; i < 2_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(
              String.format(
                  "{_id: %d, field1: 'mongo_%d', f: 'bar', f1: 'bar', f2: 'bar', f3: 'bar'}",
                  numDocs, numDocs));
      addDocument(bsonDocument);
      numDocs += 1;
    }
    for (int i = 0; i < 3_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(
              String.format(
                  "{_id: %d, field1: 'mongo_%d', f: 'baz', f1: 'baz', f2: 'baz', f3: 'baz'}",
                  numDocs, numDocs));
      addDocument(bsonDocument);
      numDocs += 1;
    }

    MetaResults metaResults =
        executeQueryAndGetMetaResults(
            this.searchIndexWithPartitions, queryType, drillSidewaysCollectorQueryDef);

    assertEquals(2000L, metaResults.count().getTotalOrLower().longValue());

    Map<String, FacetInfo> facets = metaResults.facet().get();
    assertEquals(3, facets.size());

    List<FacetBucket> facet1Buckets = facets.get("facet1").buckets();
    assertEquals(1, facet1Buckets.size());
    assertStringBucket(facet1Buckets, 0, "bar", 2000L);

    List<FacetBucket> facet2Buckets = facets.get("facet2").buckets();
    assertEquals(3, facet2Buckets.size());
    assertStringBucket(facet2Buckets, 0, "baz", 3000L);
    assertStringBucket(facet2Buckets, 1, "bar", 2000L);
    assertStringBucket(facet2Buckets, 2, "foo", 1000L);

    List<FacetBucket> facet3Buckets = facets.get("facet3").buckets();
    assertEquals(3, facet3Buckets.size());
    assertStringBucket(facet3Buckets, 0, "baz", 3000L);
    assertStringBucket(facet3Buckets, 1, "bar", 2000L);
    assertStringBucket(facet3Buckets, 2, "foo", 1000L);
  }

  private void testDrillSidewaysGenericForNumericType(
      QueryType queryType, FieldDefinition filterFieldDefinition) throws Exception {
    DocumentFieldDefinitionBuilder facetIndexMappingsDrillSideways =
        DocumentFieldDefinitionBuilder.builder()
            .field("f1", filterFieldDefinition)
            .field(
                "f2",
                FieldDefinitionBuilder.builder()
                    .number(NumericFieldDefinitionBuilder.builder().buildNumberField())
                    .build())
            .field(
                "f3",
                FieldDefinitionBuilder.builder()
                    .numberFacet(NumericFieldDefinitionBuilder.builder().buildNumberFacetField())
                    .build());
    CompoundOperator compoundOperatorGenericDrillSideways =
        OperatorBuilder.compound()
            .should(EXISTS_OPERATOR)
            .must(
                OperatorBuilder.range()
                    .path("f1")
                    .numericBounds(
                        Optional.of(new LongPoint(4L)), Optional.of(new LongPoint(5L)), true, false)
                    .doesNotAffect(List.of("facet2", "facet3"))
                    .build())
            .build();

    SearchIndexDefinitionGeneration partitionedIndexDefinitionGenerationDrillSideways =
        getSearchIndexDefinitionGeneration(facetIndexMappingsDrillSideways);

    List<BsonNumber> boundaries =
        List.of(new BsonInt32(3), new BsonInt32(4), new BsonInt32(5), new BsonInt32(6));
    CollectorQuery drillSidewaysCollectorQueryDef =
        CollectorQueryBuilder.builder()
            .collector(
                CollectorBuilder.facet()
                    .operator(compoundOperatorGenericDrillSideways)
                    .facetDefinitions(
                        Map.of(
                            "facet1",
                                FacetDefinitionBuilder.numeric()
                                    .boundaries(boundaries)
                                    .path("f1")
                                    .build(),
                            "facet2",
                                FacetDefinitionBuilder.numeric()
                                    .boundaries(boundaries)
                                    .path("f2")
                                    .build(),
                            "facet3",
                                FacetDefinitionBuilder.numeric()
                                    .boundaries(boundaries)
                                    .path("f3")
                                    .build()))
                    .withDrillSideways()
                    .build())
            .index(partitionedIndexDefinitionGenerationDrillSideways.getIndexDefinition().getName())
            .returnStoredSource(false)
            .build();

    setupIndexWithPartitions(partitionedIndexDefinitionGenerationDrillSideways);
    @Var int numDocs = 0;
    for (int i = 0; i < 1_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(
              String.format(
                  "{_id: %d, field1: 'mongo_%d', f: 3, f1: 3, f2: 3, f3: 3}", numDocs, numDocs));
      addDocument(bsonDocument);
      numDocs += 1;
    }
    for (int i = 0; i < 2_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(
              String.format(
                  "{_id: %d, field1: 'mongo_%d', f: 4, f1: 4, f2: 4, f3: 4}", numDocs, numDocs));
      addDocument(bsonDocument);
      numDocs += 1;
    }
    for (int i = 0; i < 3_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(
              String.format(
                  "{_id: %d, field1: 'mongo_%d', f: 5, f1: 5, f2: 5, f3: 5}", numDocs, numDocs));
      addDocument(bsonDocument);
      numDocs += 1;
    }

    MetaResults metaResults =
        executeQueryAndGetMetaResults(
            this.searchIndexWithPartitions, queryType, drillSidewaysCollectorQueryDef);

    assertEquals(2000L, metaResults.count().getTotalOrLower().longValue());

    Map<String, FacetInfo> facets = metaResults.facet().get();
    assertEquals(3, facets.size());

    List<FacetBucket> facet1Buckets = facets.get("facet1").buckets();
    assertEquals(3, facet1Buckets.size());
    assertNumericBucket(facet1Buckets, 0, 3, 0L);
    assertNumericBucket(facet1Buckets, 1, 4, 2000L);
    assertNumericBucket(facet1Buckets, 2, 5, 0L);

    List<FacetBucket> facet2Buckets = facets.get("facet2").buckets();
    assertEquals(3, facet2Buckets.size());
    assertNumericBucket(facet2Buckets, 0, 3, 1000L);
    assertNumericBucket(facet2Buckets, 1, 4, 2000L);
    assertNumericBucket(facet2Buckets, 2, 5, 3000L);

    List<FacetBucket> facet3Buckets = facets.get("facet3").buckets();
    assertEquals(3, facet3Buckets.size());
    assertNumericBucket(facet3Buckets, 0, 3, 1000L);
    assertNumericBucket(facet3Buckets, 1, 4, 2000L);
    assertNumericBucket(facet3Buckets, 2, 5, 3000L);
  }

  private void testDrillSidewaysGenericForDateType(
      QueryType queryType, FieldDefinition filterFieldDefinition) throws Exception {
    DocumentFieldDefinitionBuilder facetIndexMappingsDrillSideways =
        DocumentFieldDefinitionBuilder.builder()
            .field("f1", filterFieldDefinition)
            .field(
                "f2",
                FieldDefinitionBuilder.builder()
                    .date(DateFieldDefinitionBuilder.builder().build())
                    .build())
            .field(
                "f3",
                FieldDefinitionBuilder.builder()
                    .dateFacet(DateFacetFieldDefinitionBuilder.builder().build())
                    .build());
    CompoundOperator compoundOperatorGenericDrillSideways =
        OperatorBuilder.compound()
            .should(EXISTS_OPERATOR)
            .must(
                OperatorBuilder.range()
                    .path("f1")
                    .dateBounds(
                        Optional.of(new DatePoint(DATE_2)),
                        Optional.of(new DatePoint(DATE_3)),
                        true,
                        false)
                    .doesNotAffect(List.of("facet2", "facet3"))
                    .build())
            .build();

    SearchIndexDefinitionGeneration partitionedIndexDefinitionGenerationDrillSideways =
        getSearchIndexDefinitionGeneration(facetIndexMappingsDrillSideways);

    List<BsonDateTime> boundaries =
        List.of(
            new BsonDateTime(DATE_1.getTime()),
            new BsonDateTime(DATE_2.getTime()),
            new BsonDateTime(DATE_3.getTime()),
            new BsonDateTime(DATE_4.getTime()));
    CollectorQuery drillSidewaysCollectorQueryDef =
        CollectorQueryBuilder.builder()
            .collector(
                CollectorBuilder.facet()
                    .operator(compoundOperatorGenericDrillSideways)
                    .facetDefinitions(
                        Map.of(
                            "facet1",
                            FacetDefinitionBuilder.date().boundaries(boundaries).path("f1").build(),
                            "facet2",
                            FacetDefinitionBuilder.date().boundaries(boundaries).path("f2").build(),
                            "facet3",
                            FacetDefinitionBuilder.date()
                                .boundaries(boundaries)
                                .path("f3")
                                .build()))
                    .withDrillSideways()
                    .build())
            .index(partitionedIndexDefinitionGenerationDrillSideways.getIndexDefinition().getName())
            .returnStoredSource(false)
            .build();

    setupIndexWithPartitions(partitionedIndexDefinitionGenerationDrillSideways);
    @Var int numDocs = 0;
    for (int i = 0; i < 1_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(
              String.format(
                  """
                  {
                    _id: %d,
                    field1: 'mongo_%d',
                    f:  ISODate('2025-11-03T00:00:00Z'),
                    f1: ISODate('2025-11-03T00:00:00Z'),
                    f2: ISODate('2025-11-03T00:00:00Z'),
                    f3: ISODate('2025-11-03T00:00:00Z')
                  }
                  """,
                  numDocs, numDocs));
      addDocument(bsonDocument);
      numDocs += 1;
    }
    for (int i = 0; i < 2_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(
              String.format(
                  """
                  {
                    _id: %d,
                    field1: 'mongo_%d',
                    f:  ISODate('2025-11-04T00:00:00Z'),
                    f1: ISODate('2025-11-04T00:00:00Z'),
                    f2: ISODate('2025-11-04T00:00:00Z'),
                    f3: ISODate('2025-11-04T00:00:00Z')
                  }
                  """,
                  numDocs, numDocs));
      addDocument(bsonDocument);
      numDocs += 1;
    }
    for (int i = 0; i < 3_000; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(
              String.format(
                  """
                  {
                    _id: %d,
                    field1: 'mongo_%d',
                    f:  ISODate('2025-11-05T00:00:00Z'),
                    f1: ISODate('2025-11-05T00:00:00Z'),
                    f2: ISODate('2025-11-05T00:00:00Z'),
                    f3: ISODate('2025-11-05T00:00:00Z')
                  }
                  """,
                  numDocs, numDocs));
      addDocument(bsonDocument);
      numDocs += 1;
    }

    MetaResults metaResults =
        executeQueryAndGetMetaResults(
            this.searchIndexWithPartitions, queryType, drillSidewaysCollectorQueryDef);

    assertEquals(2000L, metaResults.count().getTotalOrLower().longValue());

    Map<String, FacetInfo> facets = metaResults.facet().get();
    assertEquals(3, facets.size());

    List<FacetBucket> facet1Buckets = facets.get("facet1").buckets();
    assertEquals(3, facet1Buckets.size());
    assertDateBucket(facet1Buckets, 0, DATE_1.getTime(), 0L);
    assertDateBucket(facet1Buckets, 1, DATE_2.getTime(), 2000L);
    assertDateBucket(facet1Buckets, 2, DATE_3.getTime(), 0L);

    List<FacetBucket> facet2Buckets = facets.get("facet2").buckets();
    assertEquals(3, facet2Buckets.size());
    assertDateBucket(facet2Buckets, 0, DATE_1.getTime(), 1000L);
    assertDateBucket(facet2Buckets, 1, DATE_2.getTime(), 2000L);
    assertDateBucket(facet2Buckets, 2, DATE_3.getTime(), 3000L);

    List<FacetBucket> facet3Buckets = facets.get("facet3").buckets();
    assertEquals(3, facet3Buckets.size());
    assertDateBucket(facet3Buckets, 0, DATE_1.getTime(), 1000L);
    assertDateBucket(facet3Buckets, 1, DATE_2.getTime(), 2000L);
    assertDateBucket(facet3Buckets, 2, DATE_3.getTime(), 3000L);
  }

  /** Adds documents to both indexes. */
  private void addDocument(BsonDocument bsonDocument)
      throws IOException, FieldExceededLimitsException {
    ObjectId indexId = new ObjectId();
    bsonDocument.append(indexId.toString(), new BsonDocument("_id", bsonDocument.get("_id")));
    RawBsonDocument document = BsonUtils.documentToRaw(bsonDocument);
    var docEvent =
        DocumentEvent.createInsert(
            DocumentMetadata.fromMetadataNamespace(Optional.of(document), indexId), document);
    this.searchIndexWithPartitions.getWriter().updateIndex(docEvent);
    this.searchIndexNoPartition.getWriter().updateIndex(docEvent);
  }

  private MetaResults executeQueryAndGetMetaResults(
      InitializedSearchIndex index, QueryType queryType, SearchQuery queryDefinition)
      throws IOException, InvalidQueryException, InterruptedException, ReaderClosedException {
    // Ensure that all the documents updates will be visible in the tests.
    index.getReader().refresh();
    MetaResults metaResults =
        switch (queryType) {
          case INTERMEDIATE -> {
            SearchProducerAndMetaProducer searchProducerAndMetaProducer =
                intermediateQuery(index, queryDefinition);
            FacetMergingBatchProducer metaBatchProducer =
                (FacetMergingBatchProducer) searchProducerAndMetaProducer.metaBatchProducer;
            yield metaBatchProducer.getMetaResultsAndClose(queryDefinition.count().type());
          }
          case NON_INTERMEDIATE -> query(index, queryDefinition).metaResults;
        };
    Check.argNotNull(metaResults, "metaResults");
    return metaResults;
  }

  private List<BsonDocument> executeQueryAndGetResults(
      InitializedSearchIndex index, QueryType queryType)
      throws IOException, InvalidQueryException, InterruptedException, ReaderClosedException {
    // Ensure that all the documents updates will be visible in the tests.
    index.getReader().refresh();
    BatchProducer searchProducer =
        switch (queryType) {
          case INTERMEDIATE -> intermediateQuery(index, QUERY_DEFINITION).searchBatchProducer;
          case NON_INTERMEDIATE -> query(index, QUERY_DEFINITION).searchBatchProducer;
        };
    Check.argNotNull(searchProducer, "searchProducer");
    int docsRequested = 27;
    return getResults(docsRequested, searchProducer);
  }

  private void checkResultsAreIdenticalWithAndWithoutPartition(QueryType queryType)
      throws IOException, InvalidQueryException, InterruptedException, ReaderClosedException {
    List<BsonDocument> resultsWithPartition =
        executeQueryAndGetResults(this.searchIndexWithPartitions, queryType);
    List<BsonDocument> resultsNoPartition =
        executeQueryAndGetResults(this.searchIndexNoPartition, queryType);
    assertEquals(resultsNoPartition, resultsWithPartition);
  }

  private List<BsonDocument> queryIndexWithPartitions(QueryType queryType)
      throws IOException, InvalidQueryException, InterruptedException, ReaderClosedException {
    return executeQueryAndGetResults(this.searchIndexWithPartitions, queryType);
  }

  @Test
  public void query_cancelDuringFacetMerge_releasesPinnedReferences() throws Exception {
    assertFacetCancellationReleasesReferences("mergeToResult");
  }

  @Test
  public void query_cancelDuringFacetMetadataConversion_releasesPinnedReferences()
      throws Exception {
    assertFacetCancellationReleasesReferences("getMetaResultsAndClose");
  }

  private void assertFacetCancellationReleasesReferences(String methodName) throws Exception {
    var reader =
        (MultiLuceneSearchIndexReader)
            ((MeteredSearchIndexReader) this.searchIndexWithPartitions.getReader()).unwrap();
    var partitions = getUnderlyingReaders(reader);
    var refCountsBefore = new ArrayList<Integer>();
    for (var partition : partitions) {
      refCountsBefore.add(getCurrentSearcherRefCount(partition));
    }
    var expected = new CancellationException("cancel during " + methodName);

    try (var snapshot = reader.acquireQuerySnapshot(false);
        var cancellation =
            QueryCancellation.openScope(
                () -> {
                  // Inject cancellation only at the requested merge stage, after partitions
                  // have transferred their reader references to the result producers.
                  boolean atStage =
                      StackWalker.getInstance()
                          .walk(
                              frames ->
                                  frames.anyMatch(
                                      frame ->
                                          frame
                                                  .getClassName()
                                                  .equals(FacetMergingBatchProducer.class.getName())
                                              && frame.getMethodName().equals(methodName)));
                  if (atStage) {
                    throw expected;
                  }
                })) {
      var actual =
          Assert.assertThrows(
              CancellationException.class,
              () ->
                  snapshot.query(
                      COLLECTOR_QUERY_DEF,
                      QueryCursorOptions.empty(),
                      BatchSizeStrategySelector.forQuery(
                          COLLECTOR_QUERY_DEF, QueryCursorOptions.empty()),
                      new QueryOptimizationFlags(true)));
      Assert.assertSame(expected, actual);
    }

    for (int i = 0; i < partitions.size(); i++) {
      assertEquals((int) refCountsBefore.get(i), getCurrentSearcherRefCount(partitions.get(i)));
    }
  }

  @Theory
  public void deepCountOnly_withoutPinnedSnapshot_ownsEmptyPartitionProducers(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    var readers = List.of(mock(LuceneSearchIndexReader.class), mock(LuceneSearchIndexReader.class));
    var producers = List.of(mock(BatchProducer.class), mock(BatchProducer.class));
    var multi =
        new MultiLuceneSearchIndexReader(
            readers, mock(DynamicFeatureFlagRegistry.class), Optional.empty());
    var flags = new QueryOptimizationFlags(true);
    var query =
        SearchQuery.fromBson(
            BsonDocument.parse(
                "{vectorSearch:{path:'v',queryVector:[1],stream:true},count:{type:'total'}}"));
    var options = QueryCursorOptions.empty();
    var sizing = BatchSizeStrategySelector.forQuery(query, options);
    for (int i = 0; i < readers.size(); i++) {
      int count = i + 2;
      Mockito.when(readers.get(i).query(any(), any(), any(), any()))
          .thenReturn(
              new SearchProducerAndMetaResults(
                  producers.get(i), new MetaResults(CountResult.totalCount(count))));
      Mockito.when(readers.get(i).intermediateQuery(any(), any(), any(), any()))
          .thenReturn(
              new SearchProducerAndMetaProducer(
                  producers.get(i), new CountMetaBatchProducer(count)));
    }
    switch (queryType) {
      case NON_INTERMEDIATE -> {
        var result = multi.query(query, options, sizing, flags);
        result.searchBatchProducer.close();
        assertEquals(5L, result.metaResults.count().getTotalOrLower().longValue());
      }
      case INTERMEDIATE -> {
        var result = multi.intermediateQuery(query, options, sizing, flags);
        result.searchBatchProducer.close();
        var size = Bytes.ofKibi(16);
        result.metaBatchProducer.execute(size, BatchCursorOptions.empty());
        var count =
            result.metaBatchProducer.getNextBatch(size).get(0).asDocument().getInt64("count");
        assertEquals(5L, count.getValue());
        result.metaBatchProducer.close();
      }
    }
    for (var producer : producers) {
      verify(producer).close();
    }
  }

  @Test
  public void testOmitResultsClosesSearcherReferencesForAllPartitions() throws Exception {
    @Var SearchIndexReader reader = this.searchIndexWithPartitions.getReader();
    if (reader instanceof MeteredSearchIndexReader meteredReader) {
      reader = meteredReader.unwrap();
    }
    assertTrue(reader instanceof MultiLuceneSearchIndexReader);
    MultiLuceneSearchIndexReader multiReader = (MultiLuceneSearchIndexReader) reader;

    List<LuceneSearchIndexReader> underlyingReaders = getUnderlyingReaders(multiReader);
    List<Integer> refCountsBefore = new ArrayList<>(underlyingReaders.size());
    for (LuceneSearchIndexReader partitionReader : underlyingReaders) {
      refCountsBefore.add(getCurrentSearcherRefCount(partitionReader));
    }

    SearchProducerAndMetaResults result =
        multiReader.query(
            QUERY_DEFINITION,
            QueryCursorOptions.empty(),
            BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty()),
            new QueryOptimizationFlags(true));
    result.searchBatchProducer.close();

    for (int i = 0; i < underlyingReaders.size(); i++) {
      int refCountAfter = getCurrentSearcherRefCount(underlyingReaders.get(i));
      assertEquals((int) refCountsBefore.get(i), refCountAfter);
    }
  }

  @Test
  public void testConcurrentQueryUsesExecutor() throws Exception {
    // Add some documents to ensure there are results
    int numDocs = 5;
    for (int i = 0; i < numDocs; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'test_%d'}", i, i));
      addDocument(bsonDocument);
    }
    this.searchIndexWithPartitions.getReader().refresh();

    // Execute a concurrent query and get results
    List<BsonDocument> results =
        queryWithDefinition(this.searchIndexWithPartitions, QUERY_DEFINITION);

    // Verify the executor was used (execute is called by TaskExecutor for parallel execution)
    verify(this.concurrentSearchExecutor, atLeast(1)).execute(any());

    // Verify all documents were returned
    assertEquals(numDocs, results.size());

    // Verify each result has expected structure (document ID and search score)
    for (BsonDocument result : results) {
      assertTrue("Result should contain _id", result.containsKey("_id"));
      assertTrue("Result should contain $searchScore", result.containsKey("$searchScore"));
      assertEquals(
          "Score should be 1.0 (constant score)",
          1.0,
          result.getDouble("$searchScore").getValue(),
          0.001);
    }
  }

  @Test
  public void testNonConcurrentQueryDoesNotUseExecutor() throws Exception {
    // Add some documents to ensure there are results
    int numDocs = 5;
    for (int i = 0; i < numDocs; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'test_%d'}", i, i));
      addDocument(bsonDocument);
    }
    this.searchIndexWithPartitions.getReader().refresh();

    // Execute a non-concurrent query and get results
    List<BsonDocument> results =
        queryWithDefinition(this.searchIndexWithPartitions, NON_CONCURRENT_QUERY_DEFINITION);

    // Verify the executor was NOT used for parallel partition execution
    verify(this.concurrentSearchExecutor, never()).execute(any());

    // Verify all documents were returned
    assertEquals(numDocs, results.size());

    // Verify each result has expected structure
    for (BsonDocument result : results) {
      assertTrue("Result should contain _id", result.containsKey("_id"));
      assertTrue("Result should contain $searchScore", result.containsKey("$searchScore"));
    }
  }

  @Test
  public void testNonConcurrentQueryReturnsCorrectResults() throws Exception {
    // Add some documents
    int numDocs = 10;
    for (int i = 0; i < numDocs; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d'}", i, i));
      addDocument(bsonDocument);
    }
    this.searchIndexWithPartitions.getReader().refresh();

    // Query with concurrent=false and collect all results
    List<BsonDocument> results =
        queryWithDefinition(this.searchIndexWithPartitions, NON_CONCURRENT_QUERY_DEFINITION);

    // Verify correct number of results
    assertEquals(numDocs, results.size());

    // Verify all document IDs are present (0 through numDocs-1)
    Set<Integer> returnedIds =
        results.stream().map(doc -> doc.getInt32("_id").getValue()).collect(Collectors.toSet());
    for (int i = 0; i < numDocs; i++) {
      assertTrue("Result should contain document with _id " + i, returnedIds.contains(i));
    }
  }

  @Test
  public void testConcurrentAndNonConcurrentQueryReturnSameResults() throws Exception {
    // Add documents
    int numDocs = 10;
    for (int i = 0; i < numDocs; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d'}", i, i));
      addDocument(bsonDocument);
    }
    this.searchIndexWithPartitions.getReader().refresh();

    // Query with concurrent=true
    List<BsonDocument> concurrentResults =
        queryWithDefinition(this.searchIndexWithPartitions, QUERY_DEFINITION);

    // Query with concurrent=false
    List<BsonDocument> sequentialResults =
        queryWithDefinition(this.searchIndexWithPartitions, NON_CONCURRENT_QUERY_DEFINITION);

    // Both should return the same number of documents
    assertEquals(concurrentResults.size(), sequentialResults.size());
    assertEquals(numDocs, concurrentResults.size());

    // Extract and compare document IDs from both result sets
    Set<Integer> concurrentIds =
        concurrentResults.stream()
            .map(doc -> doc.getInt32("_id").getValue())
            .collect(Collectors.toSet());
    Set<Integer> sequentialIds =
        sequentialResults.stream()
            .map(doc -> doc.getInt32("_id").getValue())
            .collect(Collectors.toSet());

    // Both should contain the same document IDs
    assertEquals(
        "Concurrent and sequential queries should return the same document IDs",
        concurrentIds,
        sequentialIds);

    // Verify all expected IDs are present
    for (int i = 0; i < numDocs; i++) {
      assertTrue("Both results should contain document with _id " + i, concurrentIds.contains(i));
    }
  }

  @Test
  public void testConcurrentQueryWithFeatureFlagDisabledDoesNotHaveConcurrentExecutor()
      throws Exception {
    // Create a new executor
    NamedExecutorService testExecutor =
        Executors.fixedSizeThreadScheduledExecutor(
            "testFeatureFlagDisabledExecutor", 1, new SimpleMeterRegistry());

    // Create an index with the CONCURRENT_INDEX_PARTITION_SEARCH feature flag disabled
    InitializedSearchIndex indexWithFlagDisabled =
        createSearchIndex(
            MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION,
            testExecutor,
            FEATURE_FLAGS_CONCURRENT_DISABLED);

    try {
      // Verify the MultiReader does NOT have a concurrent executor when feature flag is disabled
      @Var SearchIndexReader reader = indexWithFlagDisabled.getReader();
      if (reader instanceof MeteredSearchIndexReader meteredReader) {
        reader = meteredReader.unwrap();
      }
      assertTrue(
          "Reader should be MultiLuceneSearchIndexReader for partitioned index",
          reader instanceof MultiLuceneSearchIndexReader);
      MultiLuceneSearchIndexReader multiReader = (MultiLuceneSearchIndexReader) reader;

      // Use reflection to verify the concurrentSearchExecutor field is empty
      var taskExecutorField =
          MultiLuceneSearchIndexReader.class.getDeclaredField("concurrentSearchExecutor");
      taskExecutorField.setAccessible(true);
      @SuppressWarnings("unchecked")
      Optional<Object> taskExecutor = (Optional<Object>) taskExecutorField.get(multiReader);
      assertTrue(
          "Concurrent executor should be empty when feature flag is disabled",
          taskExecutor.isEmpty());

      // Add some documents and verify queries still work (sequential execution)
      int numDocs = 5;
      for (int i = 0; i < numDocs; i++) {
        BsonDocument bsonDocument =
            BsonDocument.parse(String.format("{_id: %d, field1: 'test_%d'}", i, i));
        addDocumentToIndex(bsonDocument, indexWithFlagDisabled);
      }
      indexWithFlagDisabled.getReader().refresh();

      // Execute a query with concurrent=true
      List<BsonDocument> results = queryWithDefinition(indexWithFlagDisabled, QUERY_DEFINITION);

      // Verify all documents were still returned (sequential execution works)
      assertEquals(numDocs, results.size());
      for (BsonDocument result : results) {
        assertTrue("Result should contain _id", result.containsKey("_id"));
        assertTrue("Result should contain $searchScore", result.containsKey("$searchScore"));
      }
    } finally {
      indexWithFlagDisabled.close();
      testExecutor.shutdown();
    }
  }

  @Test
  public void testConcurrentQueryWithFeatureFlagEnabledHasConcurrentExecutor() throws Exception {
    // Create a new executor
    NamedExecutorService testExecutor =
        Executors.fixedSizeThreadScheduledExecutor(
            "testFeatureFlagEnabledExecutor", 1, new SimpleMeterRegistry());

    // Create an index with the CONCURRENT_INDEX_PARTITION_SEARCH feature flag enabled
    InitializedSearchIndex indexWithFlagEnabled =
        createSearchIndex(
            MOCK_DYNAMIC_MULTI_FACET_INDEX_PARTITION_DEFINITION_GENERATION,
            testExecutor,
            FEATURE_FLAGS);

    try {
      // Verify the MultiReader HAS a concurrent executor when feature flag is enabled
      @Var SearchIndexReader reader = indexWithFlagEnabled.getReader();
      if (reader instanceof MeteredSearchIndexReader meteredReader) {
        reader = meteredReader.unwrap();
      }
      assertTrue(
          "Reader should be MultiLuceneSearchIndexReader for partitioned index",
          reader instanceof MultiLuceneSearchIndexReader);
      MultiLuceneSearchIndexReader multiReader = (MultiLuceneSearchIndexReader) reader;

      // Use reflection to verify the concurrentSearchExecutor field is present
      var taskExecutorField =
          MultiLuceneSearchIndexReader.class.getDeclaredField("concurrentSearchExecutor");
      taskExecutorField.setAccessible(true);
      @SuppressWarnings("unchecked")
      Optional<Object> taskExecutor = (Optional<Object>) taskExecutorField.get(multiReader);
      assertTrue(
          "Concurrent executor should be present when feature flag is enabled",
          taskExecutor.isPresent());

      // Add some documents and verify queries work
      int numDocs = 5;
      for (int i = 0; i < numDocs; i++) {
        BsonDocument bsonDocument =
            BsonDocument.parse(String.format("{_id: %d, field1: 'test_%d'}", i, i));
        addDocumentToIndex(bsonDocument, indexWithFlagEnabled);
      }
      indexWithFlagEnabled.getReader().refresh();

      // Execute a query with concurrent=true
      List<BsonDocument> results = queryWithDefinition(indexWithFlagEnabled, QUERY_DEFINITION);

      // Verify all documents were returned
      assertEquals(numDocs, results.size());
      for (BsonDocument result : results) {
        assertTrue("Result should contain _id", result.containsKey("_id"));
        assertTrue("Result should contain $searchScore", result.containsKey("$searchScore"));
      }
    } finally {
      indexWithFlagEnabled.close();
      testExecutor.shutdown();
    }
  }

  /** Adds a document to a specific index. */
  private void addDocumentToIndex(BsonDocument bsonDocument, InitializedSearchIndex index)
      throws IOException, FieldExceededLimitsException {
    ObjectId indexId = new ObjectId();
    bsonDocument.append(indexId.toString(), new BsonDocument("_id", bsonDocument.get("_id")));
    RawBsonDocument document = BsonUtils.documentToRaw(bsonDocument);
    var docEvent =
        DocumentEvent.createInsert(
            DocumentMetadata.fromMetadataNamespace(Optional.of(document), indexId), document);
    index.getWriter().updateIndex(docEvent);
  }

  /** Helper method to execute a query with a specific query definition and return all results. */
  private List<BsonDocument> queryWithDefinition(
      InitializedSearchIndex index, OperatorQuery queryDefinition)
      throws IOException, InvalidQueryException, InterruptedException, ReaderClosedException {
    index.getReader().refresh();
    BatchProducer searchProducer =
        index
            .getReader()
            .query(
                queryDefinition,
                QueryCursorOptions.empty(),
                BatchSizeStrategySelector.forQuery(queryDefinition, QueryCursorOptions.empty()),
                QueryOptimizationFlags.DEFAULT_OPTIONS)
            .searchBatchProducer;
    Check.argNotNull(searchProducer, "searchProducer");

    int docsRequested = 100;
    var cursorOptions = BatchCursorOptionsBuilder.builder().docsRequested(docsRequested).build();
    Bytes sizeLimit = CursorConfig.DEFAULT_BSON_SIZE_SOFT_LIMIT;
    List<BsonDocument> results = new ArrayList<>();

    while (!searchProducer.isExhausted()) {
      searchProducer.execute(sizeLimit, cursorOptions);
      BsonArray array = searchProducer.getNextBatch(sizeLimit);
      for (var value : array.getValues()) {
        results.add(value.asDocument());
      }
    }
    searchProducer.close();
    return results;
  }

  private enum QueryType {
    INTERMEDIATE,
    NON_INTERMEDIATE,
  }

  @Test
  public void testConcurrentFacetQueryUsesExecutor() throws Exception {
    // Add some documents with facet values to ensure there are results
    @Var int id = 0;
    for (int i = 0; i < 100; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'foo'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    for (int i = 0; i < 100; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'bar'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    this.searchIndexWithPartitions.getReader().refresh();

    // Execute a concurrent facet query and get meta results
    MetaResults metaResults =
        executeQueryAndGetMetaResults(
            this.searchIndexWithPartitions, QueryType.NON_INTERMEDIATE, CONCURRENT_FACET_QUERY_DEF);

    // Verify the executor was used (execute is called by TaskExecutor for parallel execution)
    verify(this.concurrentSearchExecutor, atLeast(1)).execute(any());

    // Verify facet results are present and correct
    assertTrue("Meta results should have facet info", metaResults.facet().isPresent());
    Map<String, FacetInfo> facets = metaResults.facet().get();
    assertEquals(1, facets.size());
    assertTrue("Should have 'facet' key", facets.containsKey("facet"));

    List<FacetBucket> buckets = facets.get("facet").buckets();
    assertEquals(2, buckets.size());
    assertStringBucket(buckets, 0, "bar", 100L);
    assertStringBucket(buckets, 1, "foo", 100L);
  }

  @Test
  public void testNonConcurrentFacetQueryDoesNotUseExecutor() throws Exception {
    // Add some documents with facet values
    @Var int id = 0;
    for (int i = 0; i < 100; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'foo'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    for (int i = 0; i < 100; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'bar'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    this.searchIndexWithPartitions.getReader().refresh();

    // Execute a non-concurrent facet query and get meta results
    MetaResults metaResults =
        executeQueryAndGetMetaResults(
            this.searchIndexWithPartitions,
            QueryType.NON_INTERMEDIATE,
            NON_CONCURRENT_FACET_QUERY_DEF);

    // Verify the executor was NOT used for parallel partition execution
    verify(this.concurrentSearchExecutor, never()).execute(any());

    // Verify facet results are present and correct
    assertTrue("Meta results should have facet info", metaResults.facet().isPresent());
    Map<String, FacetInfo> facets = metaResults.facet().get();
    assertEquals(1, facets.size());

    List<FacetBucket> buckets = facets.get("facet").buckets();
    assertEquals(2, buckets.size());
    assertStringBucket(buckets, 0, "bar", 100L);
    assertStringBucket(buckets, 1, "foo", 100L);
  }

  @Test
  public void testConcurrentAndNonConcurrentFacetQueryReturnSameResults() throws Exception {
    // Add documents with multiple facet values
    @Var int id = 0;
    for (int i = 0; i < 500; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'foo'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    for (int i = 0; i < 300; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'bar'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    for (int i = 0; i < 200; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'baz'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    this.searchIndexWithPartitions.getReader().refresh();

    // Query with concurrent=true
    MetaResults concurrentResults =
        executeQueryAndGetMetaResults(
            this.searchIndexWithPartitions, QueryType.NON_INTERMEDIATE, CONCURRENT_FACET_QUERY_DEF);

    // Query with concurrent=false
    MetaResults sequentialResults =
        executeQueryAndGetMetaResults(
            this.searchIndexWithPartitions,
            QueryType.NON_INTERMEDIATE,
            NON_CONCURRENT_FACET_QUERY_DEF);

    // Both should return the same count
    assertEquals(
        concurrentResults.count().getTotalOrLower(), sequentialResults.count().getTotalOrLower());
    assertEquals(1000L, concurrentResults.count().getTotalOrLower().longValue());

    // Both should return the same facet buckets
    assertTrue(concurrentResults.facet().isPresent());
    assertTrue(sequentialResults.facet().isPresent());

    Map<String, FacetInfo> concurrentFacets = concurrentResults.facet().get();
    Map<String, FacetInfo> sequentialFacets = sequentialResults.facet().get();

    assertEquals(concurrentFacets.size(), sequentialFacets.size());

    List<FacetBucket> concurrentBuckets = concurrentFacets.get("facet").buckets();
    List<FacetBucket> sequentialBuckets = sequentialFacets.get("facet").buckets();

    assertEquals(concurrentBuckets.size(), sequentialBuckets.size());
    assertEquals(3, concurrentBuckets.size());

    // Verify same bucket values and counts (buckets should be sorted by count descending)
    for (int i = 0; i < concurrentBuckets.size(); i++) {
      assertEquals(
          "Bucket IDs should match",
          concurrentBuckets.get(i).getId(),
          sequentialBuckets.get(i).getId());
      assertEquals(
          "Bucket counts should match",
          concurrentBuckets.get(i).getCount(),
          sequentialBuckets.get(i).getCount());
    }

    // Verify expected bucket values
    assertStringBucket(concurrentBuckets, 0, "foo", 500L);
    assertStringBucket(concurrentBuckets, 1, "bar", 300L);
    assertStringBucket(concurrentBuckets, 2, "baz", 200L);
  }

  @Test
  public void testConcurrentFacetIntermediateQueryUsesExecutor() throws Exception {
    // Add some documents with facet values
    @Var int id = 0;
    for (int i = 0; i < 100; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'foo'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    for (int i = 0; i < 100; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'bar'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    this.searchIndexWithPartitions.getReader().refresh();

    // Execute a concurrent facet query using intermediate query path
    MetaResults metaResults =
        executeQueryAndGetMetaResults(
            this.searchIndexWithPartitions, QueryType.INTERMEDIATE, CONCURRENT_FACET_QUERY_DEF);

    // Verify the executor was used
    verify(this.concurrentSearchExecutor, atLeast(1)).execute(any());

    // Verify facet results are present and correct
    assertTrue("Meta results should have facet info", metaResults.facet().isPresent());
    Map<String, FacetInfo> facets = metaResults.facet().get();
    assertEquals(1, facets.size());

    List<FacetBucket> buckets = facets.get("facet").buckets();
    assertEquals(2, buckets.size());
  }

  @Test
  public void testNonConcurrentFacetIntermediateQueryDoesNotUseExecutor() throws Exception {
    // Add some documents with facet values
    @Var int id = 0;
    for (int i = 0; i < 100; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'foo'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    for (int i = 0; i < 100; i++) {
      BsonDocument bsonDocument =
          BsonDocument.parse(String.format("{_id: %d, field1: 'mongo_%d', f: 'bar'}", id, id));
      addDocument(bsonDocument);
      id += 1;
    }
    this.searchIndexWithPartitions.getReader().refresh();

    // Execute a non-concurrent facet query using intermediate query path
    MetaResults metaResults =
        executeQueryAndGetMetaResults(
            this.searchIndexWithPartitions, QueryType.INTERMEDIATE, NON_CONCURRENT_FACET_QUERY_DEF);

    // Verify the executor was NOT used
    verify(this.concurrentSearchExecutor, never()).execute(any());

    // Verify facet results are present and correct
    assertTrue("Meta results should have facet info", metaResults.facet().isPresent());
    Map<String, FacetInfo> facets = metaResults.facet().get();
    assertEquals(1, facets.size());

    List<FacetBucket> buckets = facets.get("facet").buckets();
    assertEquals(2, buckets.size());
  }

  @Test
  public void query_concurrentOpenEndedVector_propagatesCancellationToPartitionWorker()
      throws Exception {
    var query =
        SearchQuery.fromBson(
            BsonDocument.parse(
                "{concurrent:true,vectorSearch:{path:'v',queryVector:[1.0],stream:true}}"));
    var options = QueryCursorOptions.empty();
    var workerEntered = new CountDownLatch(1);
    var commandThread = Thread.currentThread();
    var stopped = new CancellationException("open-ended vector query cancelled");
    var firstReader = mock(LuceneSearchIndexReader.class);
    var secondReader = mock(LuceneSearchIndexReader.class);
    var firstProducer = mock(LuceneSearchBatchProducer.class);
    var secondProducer = mock(LuceneSearchBatchProducer.class);
    var pool = spy(Executors.fixedSizeThreadPool("vector-partition", 1, new SimpleMeterRegistry()));
    try (var cancellation =
        QueryCancellation.openScope(
            () -> {
              if (Thread.currentThread() != commandThread) {
                throw stopped;
              }
            })) {
      Mockito.doAnswer(
              call -> {
                call.callRealMethod();
                awaitPartitionLatch(workerEntered);
                return null;
              })
          .when(pool)
          .execute(any());
      Mockito.when(firstReader.query(any(), any(), any(), any()))
          .thenAnswer(
              call -> {
                assertTrue(Thread.currentThread() != commandThread);
                workerEntered.countDown();
                QueryCancellation.check();
                return new SearchProducerAndMetaResults(firstProducer, MetaResults.EMPTY);
              });
      Mockito.when(secondReader.query(any(), any(), any(), any()))
          .thenReturn(new SearchProducerAndMetaResults(secondProducer, MetaResults.EMPTY));
      var reader =
          new MultiLuceneSearchIndexReader(
              List.of(firstReader, secondReader),
              drillSidewaysEnabledRegistry(),
              Optional.of(pool));
      var failure =
          Assert.assertThrows(
              RuntimeException.class,
              () ->
                  reader
                      .query(
                          query,
                          options,
                          BatchSizeStrategySelector.forQuery(query, options),
                          QueryOptimizationFlags.DEFAULT_OPTIONS)
                      .searchBatchProducer
                      .close());

      Assert.assertSame(stopped, failure.getCause());
      verify(firstProducer, never()).close();
      verify(secondProducer).close();
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void query_interruptedPartitionJoin_drainsAndClosesLateProducer() throws Exception {
    var workerEntered = new CountDownLatch(1);
    var callerFinished = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var firstReader = mock(LuceneSearchIndexReader.class);
    var secondReader = mock(LuceneSearchIndexReader.class);
    var producer = mock(LuceneSearchBatchProducer.class);
    var pool = spy(Executors.fixedSizeThreadPool("partition-drain", 1, new SimpleMeterRegistry()));
    var caller = java.util.concurrent.Executors.newSingleThreadExecutor();
    Mockito.doAnswer(
            invocation -> {
              invocation.callRealMethod();
              awaitPartitionLatch(workerEntered);
              return null;
            })
        .when(pool)
        .execute(any());
    Mockito.when(firstReader.query(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              workerEntered.countDown();
              awaitPartitionLatch(release);
              return new SearchProducerAndMetaResults(producer, MetaResults.EMPTY);
            });
    Mockito.when(secondReader.query(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              callerFinished.countDown();
              Thread.currentThread().interrupt();
              throw new IOException("interrupted caller partition");
            });
    var reader =
        new MultiLuceneSearchIndexReader(
            List.of(firstReader, secondReader), drillSidewaysEnabledRegistry(), Optional.of(pool));
    var strategy = BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty());
    try {
      var operation =
          caller.submit(
              () ->
                  reader.query(
                      QUERY_DEFINITION,
                      QueryCursorOptions.empty(),
                      strategy,
                      QueryOptimizationFlags.DEFAULT_OPTIONS));
      awaitPartitionLatch(callerFinished);

      Assert.assertThrows(TimeoutException.class, () -> operation.get(100, TimeUnit.MILLISECONDS));
      verify(producer, never()).close();
      release.countDown();
      var thrown =
          Assert.assertThrows(ExecutionException.class, () -> operation.get(5, TimeUnit.SECONDS));

      // Lucene's debug assertion detects its unfinished future when assertions are enabled.
      Truth.assertThat(thrown.getCause().getClass())
          .isAnyOf(ThreadInterruptedException.class, AssertionError.class);
      verify(producer).close();
    } finally {
      release.countDown();
      caller.shutdownNow();
      pool.shutdownNow();
    }
  }

  private static void awaitPartitionLatch(CountDownLatch latch) throws InterruptedException {
    assertTrue(latch.await(5, TimeUnit.SECONDS));
  }

  // ============================================================================
  // Exception Handling Tests for Concurrent Partition Execution
  // ============================================================================

  @Theory
  public void query_concurrentCancellation_preservesRetirementAndDeadlineTypes(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    var closing = new QueryCancellation.OwnerClosedException();
    var sibling = new QueryCancellation.OwnerClosedException();
    Truth.assertThat(
            concurrentPartitionFailure(
                queryType, closing, sibling, QueryCancellation.OwnerClosedException.class))
        .isAnyOf(closing, sibling);
    var deadline = new DeadlineExceededException();
    var other = new DeadlineExceededException();
    Truth.assertThat(
            concurrentPartitionFailure(queryType, deadline, other, DeadlineExceededException.class))
        .isAnyOf(deadline, other);
  }

  @Theory
  public void query_concurrentRegexLimit_preservesExceptionType(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    var first = new RegexLimitExceededException();
    var second = new RegexLimitExceededException();

    var thrown =
        concurrentPartitionFailure(queryType, first, second, RegexLimitExceededException.class);

    Truth.assertThat(thrown).isAnyOf(first, second);
    Assert.assertEquals(1, thrown.getSuppressed().length);
  }

  @Theory
  public void query_concurrentRegexInterruption_preservesExceptionType(
      @FromDataPoints("allQueryTypes") QueryType queryType) throws Exception {
    var first = new RegexInterruptedException();
    var second = new RegexInterruptedException();

    var thrown =
        concurrentPartitionFailure(queryType, first, second, RegexInterruptedException.class);

    Truth.assertThat(thrown).isAnyOf(first, second);
    Assert.assertEquals(1, thrown.getSuppressed().length);
  }

  private RuntimeException concurrentPartitionFailure(
      QueryType queryType,
      RuntimeException first,
      RuntimeException second,
      Class<? extends RuntimeException> exceptionType)
      throws Exception {
    LuceneSearchIndexReader firstReader = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader secondReader = mock(LuceneSearchIndexReader.class);
    Mockito.when(firstReader.query(any(), any(), any(), any())).thenThrow(first);
    Mockito.when(secondReader.query(any(), any(), any(), any())).thenThrow(second);
    Mockito.when(firstReader.intermediateQuery(any(), any(), any(), any())).thenThrow(first);
    Mockito.when(secondReader.intermediateQuery(any(), any(), any(), any())).thenThrow(second);
    var multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(firstReader, secondReader),
            drillSidewaysEnabledRegistry(),
            Optional.of(this.concurrentSearchExecutor));
    var batchSizeStrategy =
        BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty());

    return Assert.assertThrows(
        exceptionType,
        () -> {
          switch (queryType) {
            case NON_INTERMEDIATE ->
                multiReader.query(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    batchSizeStrategy,
                    QueryOptimizationFlags.DEFAULT_OPTIONS);
            case INTERMEDIATE ->
                multiReader.intermediateQuery(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    batchSizeStrategy,
                    QueryOptimizationFlags.DEFAULT_OPTIONS);
          }
        });
  }

  /**
   * Tests that IOException thrown by a partition reader is correctly propagated through the
   * concurrent query path without being wrapped or modified.
   */
  @Test
  public void testConcurrentQueryPropagatesIoException() throws Exception {
    IOException originalException = new IOException("Test IO exception from partition");
    LuceneSearchIndexReader mockReader1 = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader mockReader2 = mock(LuceneSearchIndexReader.class);

    // First reader throws IOException
    Mockito.when(mockReader1.query(any(), any(), any(), any())).thenThrow(originalException);
    // Second reader would succeed but exception should propagate first
    Mockito.when(mockReader2.query(any(), any(), any(), any()))
        .thenReturn(new SearchProducerAndMetaResults(mock(BatchProducer.class), MetaResults.EMPTY));

    MultiLuceneSearchIndexReader multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(mockReader1, mockReader2),
            drillSidewaysEnabledRegistry(),
            Optional.of(this.concurrentSearchExecutor));

    BatchSizeStrategy batchSizeStrategy =
        BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty());

    IOException thrown =
        Assert.assertThrows(
            IOException.class,
            () ->
                multiReader.query(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    batchSizeStrategy,
                    QueryOptimizationFlags.DEFAULT_OPTIONS));

    Assert.assertSame(originalException, thrown);
  }

  /**
   * Tests that InvalidQueryException thrown by a partition reader is correctly propagated through
   * the concurrent query path without being wrapped or modified.
   */
  @Test
  public void testConcurrentQueryPropagatesInvalidQueryException() throws Exception {
    InvalidQueryException originalException = new InvalidQueryException("Test invalid query");
    LuceneSearchIndexReader mockReader1 = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader mockReader2 = mock(LuceneSearchIndexReader.class);

    Mockito.when(mockReader1.query(any(), any(), any(), any())).thenThrow(originalException);
    Mockito.when(mockReader2.query(any(), any(), any(), any()))
        .thenReturn(new SearchProducerAndMetaResults(mock(BatchProducer.class), MetaResults.EMPTY));

    MultiLuceneSearchIndexReader multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(mockReader1, mockReader2),
            drillSidewaysEnabledRegistry(),
            Optional.of(this.concurrentSearchExecutor));

    BatchSizeStrategy batchSizeStrategy =
        BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty());

    InvalidQueryException thrown =
        Assert.assertThrows(
            InvalidQueryException.class,
            () ->
                multiReader.query(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    batchSizeStrategy,
                    QueryOptimizationFlags.DEFAULT_OPTIONS));

    Assert.assertSame(originalException, thrown);
  }

  /**
   * Tests that InterruptedException thrown by a partition reader is correctly propagated through
   * the concurrent query path without being wrapped or modified.
   */
  @Test
  public void testConcurrentQueryPropagatesInterruptedException() throws Exception {
    InterruptedException originalException = new InterruptedException("Test interrupted");
    LuceneSearchIndexReader mockReader1 = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader mockReader2 = mock(LuceneSearchIndexReader.class);

    Mockito.when(mockReader1.query(any(), any(), any(), any())).thenThrow(originalException);
    Mockito.when(mockReader2.query(any(), any(), any(), any()))
        .thenReturn(new SearchProducerAndMetaResults(mock(BatchProducer.class), MetaResults.EMPTY));

    MultiLuceneSearchIndexReader multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(mockReader1, mockReader2),
            drillSidewaysEnabledRegistry(),
            Optional.of(this.concurrentSearchExecutor));

    BatchSizeStrategy batchSizeStrategy =
        BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty());

    InterruptedException thrown =
        Assert.assertThrows(
            InterruptedException.class,
            () ->
                multiReader.query(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    batchSizeStrategy,
                    QueryOptimizationFlags.DEFAULT_OPTIONS));

    Assert.assertSame(originalException, thrown);
  }

  /**
   * Tests that when no partition reader throws an exception, the concurrent query completes
   * successfully.
   */
  @Test
  public void testConcurrentQuerySucceedsWithNoExceptions() throws Exception {
    LuceneSearchIndexReader mockReader1 = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader mockReader2 = mock(LuceneSearchIndexReader.class);

    SearchProducerAndMetaResults mockResult =
        new SearchProducerAndMetaResults(mock(BatchProducer.class), MetaResults.EMPTY);
    Mockito.when(mockReader1.query(any(), any(), any(), any())).thenReturn(mockResult);
    Mockito.when(mockReader2.query(any(), any(), any(), any())).thenReturn(mockResult);

    MultiLuceneSearchIndexReader multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(mockReader1, mockReader2),
            drillSidewaysEnabledRegistry(),
            Optional.of(this.concurrentSearchExecutor));

    // Should not throw any exception
    multiReader.query(
        QUERY_DEFINITION,
        QueryCursorOptions.empty(),
        BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty()),
        QueryOptimizationFlags.DEFAULT_OPTIONS);

    // Verify both readers were queried
    verify(mockReader1).query(any(), any(), any(), any());
    verify(mockReader2).query(any(), any(), any(), any());
  }

  /**
   * Tests the behavior when a partition reader throws a RuntimeException during concurrent query.
   *
   * <p>The current implementation catches all exceptions in the Callable and rethrows any
   * non-checked exception as RuntimeException from executeOnAllPartitions().
   */
  @Test
  public void testConcurrentQueryWithRuntimeException() throws Exception {
    RuntimeException originalException = new RuntimeException("Test runtime exception");
    LuceneSearchIndexReader mockReader1 = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader mockReader2 = mock(LuceneSearchIndexReader.class);

    Mockito.when(mockReader1.query(any(), any(), any(), any())).thenThrow(originalException);
    SearchProducerAndMetaResults mockResult =
        new SearchProducerAndMetaResults(mock(BatchProducer.class), MetaResults.EMPTY);
    Mockito.when(mockReader2.query(any(), any(), any(), any())).thenReturn(mockResult);

    MultiLuceneSearchIndexReader multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(mockReader1, mockReader2),
            drillSidewaysEnabledRegistry(),
            Optional.of(this.concurrentSearchExecutor));

    RuntimeException thrown =
        Assert.assertThrows(
            RuntimeException.class,
            () ->
                multiReader.query(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    BatchSizeStrategySelector.forQuery(
                        QUERY_DEFINITION, QueryCursorOptions.empty()),
                    QueryOptimizationFlags.DEFAULT_OPTIONS));
    Assert.assertSame(originalException, thrown.getCause());
  }

  // ============================================================================
  // Exception Handling Tests for Sequential Partition Execution
  // ============================================================================

  /**
   * Tests that IOException thrown by a partition reader is correctly propagated through the
   * sequential query path (when no executor is provided).
   */
  @Test
  public void testSequentialQueryPropagatesIoException() throws Exception {
    IOException originalException = new IOException("Test IO exception from partition");
    LuceneSearchIndexReader mockReader1 = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader mockReader2 = mock(LuceneSearchIndexReader.class);

    Mockito.when(mockReader1.query(any(), any(), any(), any())).thenThrow(originalException);
    Mockito.when(mockReader2.query(any(), any(), any(), any()))
        .thenReturn(new SearchProducerAndMetaResults(mock(BatchProducer.class), MetaResults.EMPTY));

    // Pass Optional.empty() for executor to get sequential processing
    MultiLuceneSearchIndexReader multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(mockReader1, mockReader2), drillSidewaysEnabledRegistry(), Optional.empty());

    BatchSizeStrategy batchSizeStrategy =
        BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty());

    IOException thrown =
        Assert.assertThrows(
            IOException.class,
            () ->
                multiReader.query(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    batchSizeStrategy,
                    QueryOptimizationFlags.DEFAULT_OPTIONS));

    Assert.assertSame(originalException, thrown);
  }

  /**
   * Tests that InvalidQueryException thrown by a partition reader is correctly propagated through
   * the sequential query path (when no executor is provided).
   */
  @Test
  public void testSequentialQueryPropagatesInvalidQueryException() throws Exception {
    InvalidQueryException originalException = new InvalidQueryException("Test invalid query");
    LuceneSearchIndexReader mockReader1 = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader mockReader2 = mock(LuceneSearchIndexReader.class);

    Mockito.when(mockReader1.query(any(), any(), any(), any())).thenThrow(originalException);
    Mockito.when(mockReader2.query(any(), any(), any(), any()))
        .thenReturn(new SearchProducerAndMetaResults(mock(BatchProducer.class), MetaResults.EMPTY));

    MultiLuceneSearchIndexReader multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(mockReader1, mockReader2), drillSidewaysEnabledRegistry(), Optional.empty());

    BatchSizeStrategy batchSizeStrategy =
        BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty());

    InvalidQueryException thrown =
        Assert.assertThrows(
            InvalidQueryException.class,
            () ->
                multiReader.query(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    batchSizeStrategy,
                    QueryOptimizationFlags.DEFAULT_OPTIONS));

    Assert.assertSame(originalException, thrown);
  }

  /**
   * Tests that InterruptedException thrown by a partition reader is correctly propagated through
   * the sequential query path (when no executor is provided).
   */
  @Test
  public void testSequentialQueryPropagatesInterruptedException() throws Exception {
    InterruptedException originalException = new InterruptedException("Test interrupted");
    LuceneSearchIndexReader mockReader1 = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader mockReader2 = mock(LuceneSearchIndexReader.class);

    Mockito.when(mockReader1.query(any(), any(), any(), any())).thenThrow(originalException);
    Mockito.when(mockReader2.query(any(), any(), any(), any()))
        .thenReturn(new SearchProducerAndMetaResults(mock(BatchProducer.class), MetaResults.EMPTY));

    MultiLuceneSearchIndexReader multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(mockReader1, mockReader2), drillSidewaysEnabledRegistry(), Optional.empty());

    BatchSizeStrategy batchSizeStrategy =
        BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty());

    InterruptedException thrown =
        Assert.assertThrows(
            InterruptedException.class,
            () ->
                multiReader.query(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    batchSizeStrategy,
                    QueryOptimizationFlags.DEFAULT_OPTIONS));

    Assert.assertSame(originalException, thrown);
  }

  /**
   * Tests that RuntimeException thrown by a partition reader is correctly propagated through the
   * sequential query path. Unlike the concurrent path where RuntimeException is swallowed, the
   * sequential path propagates it directly since there's no catch block in the simple for loop.
   */
  @Test
  public void testSequentialQueryPropagatesRuntimeException() throws Exception {
    RuntimeException originalException = new RuntimeException("Test runtime exception");
    LuceneSearchIndexReader mockReader1 = mock(LuceneSearchIndexReader.class);
    LuceneSearchIndexReader mockReader2 = mock(LuceneSearchIndexReader.class);

    Mockito.when(mockReader1.query(any(), any(), any(), any())).thenThrow(originalException);
    Mockito.when(mockReader2.query(any(), any(), any(), any()))
        .thenReturn(new SearchProducerAndMetaResults(mock(BatchProducer.class), MetaResults.EMPTY));

    MultiLuceneSearchIndexReader multiReader =
        new MultiLuceneSearchIndexReader(
            List.of(mockReader1, mockReader2), drillSidewaysEnabledRegistry(), Optional.empty());

    BatchSizeStrategy batchSizeStrategy =
        BatchSizeStrategySelector.forQuery(QUERY_DEFINITION, QueryCursorOptions.empty());

    RuntimeException thrown =
        Assert.assertThrows(
            RuntimeException.class,
            () ->
                multiReader.query(
                    QUERY_DEFINITION,
                    QueryCursorOptions.empty(),
                    batchSizeStrategy,
                    QueryOptimizationFlags.DEFAULT_OPTIONS));

    Assert.assertSame(originalException, thrown);
  }
}
