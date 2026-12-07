package com.xgen.mongot.index.lucene;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.xgen.mongot.index.definition.SearchFieldDefinitionResolver;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.TokenFieldDefinition;
import com.xgen.mongot.index.definition.VectorDimensions;
import com.xgen.mongot.index.lucene.facet.TokenFacetsStateCache;
import com.xgen.mongot.index.lucene.facet.TokenSsdvFacetState;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.index.query.collectors.FacetDefinition;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.concurrent.Executors;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.query.collectors.FacetCollectorBuilder;
import com.xgen.testing.mongot.index.query.operators.OperatorBuilder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.facet.DrillDownQuery;
import org.apache.lucene.facet.FacetResult;
import org.apache.lucene.facet.Facets;
import org.apache.lucene.facet.FacetsCollector;
import org.apache.lucene.facet.FacetsCollectorManager;
import org.apache.lucene.facet.FacetsConfig;
import org.apache.lucene.facet.MultiFacets;
import org.apache.lucene.facet.range.LongRange;
import org.apache.lucene.facet.sortedset.DefaultSortedSetDocValuesReaderState;
import org.apache.lucene.facet.sortedset.SortedSetDocValuesFacetField;
import org.apache.lucene.facet.sortedset.SortedSetDocValuesReaderState;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.TopScoreDocCollectorManager;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonValue;
import org.junit.Before;
import org.junit.Test;

public class MongotDrillSidewaysTest {
  private static final String STRING_FACET_NAME = "stringFacet";
  private static final String NUMERIC_FACET_NAME = "numericFacet";
  private static final String DATE_FACET_NAME = "dateFacet";

  private static final String NUMERIC_FACET_PATH = "numericFacetPath";
  private static final String DATE_FACET_PATH = "dateFacetPath";
  private static final String STRING_FACET_PATH = "stringFacetPath";

  private IndexSearcher searcher;
  private FacetsConfig config;
  private FacetCollector collector;
  private LuceneFacetContext facetContext;
  private FieldPath returnScope;
  private SortedSetDocValuesReaderState facetsStateCache;
  private TokenFacetsStateCache tokenFacetsStateCache;

  private Map<String, FacetDefinition> facetDefinitions;
  private MongotDrillSideways mongotDrillSideways;

  @Before
  public void setUp() {
    this.searcher = mock(IndexSearcher.class);
    this.config = mock(FacetsConfig.class);
    this.facetsStateCache = mock(SortedSetDocValuesReaderState.class);
    this.tokenFacetsStateCache = mock(TokenFacetsStateCache.class);
    this.facetContext = mock(LuceneFacetContext.class);
    this.returnScope = mock(FieldPath.class);

    this.facetDefinitions = new HashMap<>();
    this.collector =
        FacetCollectorBuilder.facet()
            .operator(OperatorBuilder.exists().path("_id").build())
            .facetDefinitions(this.facetDefinitions)
            .build();

    this.mongotDrillSideways =
        new MongotDrillSideways(
            this.searcher,
            this.config,
            this.collector,
            this.facetContext,
            Optional.of(this.returnScope),
            Optional.of(this.facetsStateCache),
            Optional.of(this.tokenFacetsStateCache),
            Optional.empty());
  }

  @Test
  public void searchSafe_saturatedPool_completesAndCanBeReused() throws Exception {
    try (var directory = new ByteBuffersDirectory();
        var writer = new IndexWriter(directory, new IndexWriterConfig())) {
      writer.addDocument(new Document());
      writer.commit();
      try (var reader = DirectoryReader.open(directory)) {
        var executor =
            Executors.singleThreadScheduledExecutor("nested-drill", new SimpleMeterRegistry());
        try {
          var config = new FacetsConfig();
          var drillSideways =
              new MongotDrillSideways(
                  new IndexSearcher(reader),
                  config,
                  this.collector,
                  this.facetContext,
                  Optional.empty(),
                  Optional.empty(),
                  Optional.empty(),
                  Optional.of(executor)) {
                @Override
                protected Facets buildFacetsResult(
                    FacetsCollector ignored, FacetsCollector[] sideways, String[] dims) {
                  // Exercise Lucene's parallel searches; facet-count construction is covered below.
                  assertEquals(2, sideways.length);
                  return new MultiFacets(Map.of());
                }
              };
          var query = new DrillDownQuery(config, new MatchAllDocsQuery());
          query.add("first", new MatchAllDocsQuery());
          query.add("second", new MatchAllDocsQuery());

          var failure = new ComputedFields.EvaluationException("invalid computed child value");
          var failOnWorker =
              new org.apache.lucene.search.FilterCollector(new FacetsCollector()) {
                @Override
                public org.apache.lucene.search.LeafCollector getLeafCollector(
                    org.apache.lucene.index.LeafReaderContext leaf) {
                  throw failure;
                }
              };
          var failing =
              new org.apache.lucene.search.CollectorManager<
                  org.apache.lucene.search.Collector, Integer>() {
                @Override
                public org.apache.lucene.search.Collector newCollector() {
                  return failOnWorker;
                }

                @Override
                public Integer reduce(
                    java.util.Collection<org.apache.lucene.search.Collector> ignored) {
                  return 0;
                }
              };
          org.junit.Assert.assertSame(
              failure,
              org.junit.Assert.assertThrows(
                  ComputedFields.EvaluationException.class,
                  () -> drillSideways.searchSafe(query, failing)));
          var first =
              executor
                  .submit(
                      () ->
                          drillSideways.searchSafe(
                              query, new TopScoreDocCollectorManager(10, Integer.MAX_VALUE)))
                  .get(5, TimeUnit.SECONDS);
          var second =
              executor
                  .submit(
                      () ->
                          drillSideways.searchSafe(
                              query, new TopScoreDocCollectorManager(10, Integer.MAX_VALUE)))
                  .get(5, TimeUnit.SECONDS);

          assertEquals(1, first.collectorResult.totalHits.value());
          assertEquals(1, second.collectorResult.totalHits.value());
        } finally {
          executor.shutdownNow();
        }
      }
    }
  }

  @Test
  public void testNoDimensionsWithEmptyCollectors() throws IOException {
    Facets result =
        this.mongotDrillSideways.buildFacetsResult(new FacetsCollector[] {}, new String[] {});
    validateFacetsResult(result, null);
  }

  @Test
  public void testBuildFacetsResultToken() throws Exception {
    when(this.facetContext.getStringFacetFieldDefinition(any(), any()))
        .thenReturn(new TokenFieldDefinition(Optional.empty()));

    var stringFacetDefinition = getStringFacetDefinition();
    var luceneDim =
        FieldName.TypeField.TOKEN.getLuceneFieldName(
            FieldPath.parse(stringFacetDefinition.path()), Optional.of(this.returnScope));

    // Structured mock setup for TokenSsdvFacetState
    TokenSsdvFacetState tokenSsdvFacetState = mock(TokenSsdvFacetState.class);

    // Mock sorted set doc values
    SortedSetDocValues sortedSetDocValues = mock(SortedSetDocValues.class);
    when(sortedSetDocValues.getValueCount()).thenReturn(10L); // Simulate non-zero doc values

    // Make TokenSsdvFacetState return mocked SortedSetDocValues
    when(tokenSsdvFacetState.getDocValues()).thenReturn(sortedSetDocValues);
    when(tokenSsdvFacetState.getField()).thenReturn(luceneDim);

    // Mock TokenFacetsStateCache behavior
    when(this.tokenFacetsStateCache.get(eq(luceneDim)))
        .thenReturn(Optional.of(tokenSsdvFacetState));

    // Add facet definition
    addFacetDefinition(stringFacetDefinition, STRING_FACET_NAME);

    // Mock FacetsCollector array
    FacetsCollector[] drillSidewaysCollectors = {mock(FacetsCollector.class)};
    String[] drillSidewaysDims = {STRING_FACET_NAME};

    Facets result =
        this.mongotDrillSideways.buildFacetsResult(drillSidewaysCollectors, drillSidewaysDims);

    assertNotNull(result);
    assertTrue(result instanceof MultiFacets);

    MultiFacets multiFacets = (MultiFacets) result;

    // Ensure one dimension exists in the facets
    List<FacetResult> facetResults = multiFacets.getAllDims(10); // Get topN dimensions
    assertEquals(1, facetResults.size());

    FacetResult stringFacetResult = facetResults.get(0);
    assertNotNull(stringFacetResult);
    assertEquals(luceneDim, stringFacetResult.dim);
  }

  @Test
  public void testNumericFacetProcessing() throws IOException, InvalidQueryException {
    mockFacetContext(
        NUMERIC_FACET_PATH, createNumericRanges(), FacetDefinition.NumericFacetDefinition.class);
    addFacetDefinition(getNumericFacetDefinition(), NUMERIC_FACET_NAME);

    FacetsCollector[] drillSidewaysCollectors = {mock(FacetsCollector.class)};
    String[] sidewaysDims = {NUMERIC_FACET_NAME};

    Facets result =
        this.mongotDrillSideways.buildFacetsResult(drillSidewaysCollectors, sidewaysDims);

    validateFacetsResult(result, NUMERIC_FACET_PATH);
  }

  @Test
  public void testDateFacetProcessing() throws IOException, InvalidQueryException {
    mockFacetContext(
        DATE_FACET_PATH, createDateRanges(), FacetDefinition.DateFacetDefinition.class);
    addFacetDefinition(getDateFacetDefinition(), DATE_FACET_NAME);

    FacetsCollector[] drillSidewaysCollectors = {mock(FacetsCollector.class)};
    String[] sidewaysDims = {DATE_FACET_NAME};

    Facets result =
        this.mongotDrillSideways.buildFacetsResult(drillSidewaysCollectors, sidewaysDims);

    validateFacetsResult(result, DATE_FACET_PATH);
  }

  @Test
  public void buildFacetsResult_legacyAndModernAliasColumns_deduplicatesDocuments()
      throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {dynamic:false,fields:{
              'a.b':{type:'numberFacet',representation:'int64'},
              a:{type:'document',fields:{b:{type:'number',representation:'int64'}}}
            }}
            """));
    var resolver =
        new SearchFieldDefinitionResolver(
            SearchIndexDefinition.fromBson(definition).forNewGeneration(),
            IndexFormatVersion.CURRENT,
            new VectorDimensions());
    var context = new LuceneFacetContext(resolver, resolver.indexCapabilities);
    var boundary =
        new FacetDefinition.NumericFacetDefinition(
            "a.b", Optional.empty(), List.of(new BsonInt32(0), new BsonInt32(10)));
    var facets =
        FacetCollectorBuilder.facet()
            .operator(OperatorBuilder.exists().path("_id").build())
            .facetDefinitions(Map.of("range", boundary))
            .build();
    var path = FieldPath.parse("a.b");
    var legacy = FieldName.TypeField.NUMBER_INT64_FACET.getLuceneFieldName(path, Optional.empty());
    var modern = FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(path, Optional.empty());
    var literal = new Document();
    literal.add(new SortedNumericDocValuesField(legacy, 5));
    var nested = new Document();
    nested.add(new SortedNumericDocValuesField(modern, 6));
    var both = new Document();
    both.add(new SortedNumericDocValuesField(legacy, 7));
    both.add(new SortedNumericDocValuesField(modern, 8));

    try (var directory = new ByteBuffersDirectory();
        var writer = new IndexWriter(directory, new IndexWriterConfig())) {
      writer.addDocuments(List.of(literal, nested, both));
      try (var reader = DirectoryReader.open(writer)) {
        var localSearcher = new IndexSearcher(reader);
        var drillSideways =
            new MongotDrillSideways(
                localSearcher,
                new FacetsConfig(),
                facets,
                context,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
        var sideHits = localSearcher.search(new MatchAllDocsQuery(), new FacetsCollectorManager());

        var result =
            drillSideways.buildFacetsResult(
                new FacetsCollector[] {sideHits}, new String[] {"range"});

        var range = result.getAllChildren(modern);
        assertEquals(3, range.value.intValue());
        assertEquals(3, range.labelValues[0].value.intValue());
      }
    }
  }

  @Test
  public void buildFacetsResult_stringFacetAndTokenAliases_countsEachLabelOnce() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            "{fields:{'a.b':{type:'stringFacet'},a:{type:'document',fields:{b:{type:'token'}}}}}"));
    var resolver =
        SearchIndexDefinition.fromBson(definition)
            .forNewGeneration()
            .createFieldDefinitionResolver(IndexFormatVersion.CURRENT);
    var context = new LuceneFacetContext(resolver, resolver.indexCapabilities);
    var query =
        FacetCollectorBuilder.facet()
            .operator(OperatorBuilder.exists().path("_id").build())
            .facetDefinitions(Map.of("color", new FacetDefinition.StringFacetDefinition("a.b", 10)))
            .build();
    var token =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("a.b"), Optional.empty());
    var config = new FacetsConfig();
    config.setMultiValued("a.b", true);
    var both = new Document();
    both.add(new SortedSetDocValuesFacetField("a.b", "red"));
    both.add(new SortedSetDocValuesField(token, new BytesRef("red")));
    var nested = new Document();
    nested.add(new SortedSetDocValuesField(token, new BytesRef("blue")));

    try (var directory = new ByteBuffersDirectory();
        var writer = new IndexWriter(directory, new IndexWriterConfig())) {
      writer.addDocument(config.build(both));
      writer.addDocument(config.build(nested));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var drillSideways =
            new MongotDrillSideways(
                searcher,
                config,
                query,
                context,
                Optional.empty(),
                Optional.of(new DefaultSortedSetDocValuesReaderState(reader, config)),
                Optional.of(TokenFacetsStateCache.create(reader, Optional.empty())),
                Optional.empty());
        var hits = searcher.search(new MatchAllDocsQuery(), new FacetsCollectorManager());

        var result =
            drillSideways.buildFacetsResult(new FacetsCollector[] {hits}, new String[] {"color"});
        var counts = result.getAllChildren("a.b");

        assertEquals(2, counts.labelValues.length);
        assertEquals("blue", counts.labelValues[0].label);
        assertEquals(1, counts.labelValues[0].value.intValue());
        assertEquals("red", counts.labelValues[1].label);
        assertEquals(1, counts.labelValues[1].value.intValue());
      }
    }
  }

  // Helper Methods (Placed at Bottom for Organization)
  private void validateFacetsResult(Facets result, String expectedPath) throws IOException {
    assertNotNull(result);
    assertTrue(result instanceof MultiFacets);

    MultiFacets multiFacets = (MultiFacets) result;
    List<FacetResult> facetResults = multiFacets.getAllDims(10);
    assertEquals(expectedPath == null ? 0 : 1, facetResults.size());

    if (expectedPath != null) {
      FacetResult facetResult = facetResults.get(0);
      assertNotNull(facetResult);
      assertEquals(expectedPath, facetResult.dim);
    }
  }

  private LongRange[] createNumericRanges() {
    return new LongRange[] {
      new LongRange("Range 1", 0L, true, 10L, true),
      new LongRange("Range 2", 10L, true, 20L, true),
      new LongRange("Range 3", 20L, true, 30L, true)
    };
  }

  private LongRange[] createDateRanges() {
    return new LongRange[] {
      new LongRange("Range 1", 1667750400000L, true, 1670438800000L, true),
      new LongRange("Range 2", 1670438800000L, true, 1673030800000L, true),
      new LongRange("Range 3", 1673030800000L, true, 1675718000000L, true)
    };
  }

  private void mockFacetContext(
      String path,
      LongRange[] ranges,
      Class<? extends FacetDefinition.BoundaryFacetDefinition<? extends BsonValue>>
          facetDefinitionClass)
      throws InvalidQueryException {
    when(this.facetContext.getBoundaryFacetPath(any(facetDefinitionClass), any())).thenReturn(path);
    when(this.facetContext.getRanges(any(facetDefinitionClass), any())).thenReturn(ranges);
  }

  private void addFacetDefinition(FacetDefinition definition, String name) {
    this.facetDefinitions.put(name, definition);
  }

  private FacetDefinition.NumericFacetDefinition getNumericFacetDefinition() {
    return new FacetDefinition.NumericFacetDefinition(
        NUMERIC_FACET_PATH,
        Optional.empty(),
        List.of(
            new BsonDouble(1.0), new BsonDouble(2.0), new BsonDouble(3.0), new BsonDouble(4.0)));
  }

  private FacetDefinition.DateFacetDefinition getDateFacetDefinition() {
    return new FacetDefinition.DateFacetDefinition(
        DATE_FACET_PATH,
        Optional.empty(),
        List.of(
            new BsonDateTime(1L),
            new BsonDateTime(2L),
            new BsonDateTime(3L),
            new BsonDateTime(4L),
            new BsonDateTime(5L)));
  }

  private FacetDefinition.StringFacetDefinition getStringFacetDefinition() {
    return new FacetDefinition.StringFacetDefinition(STRING_FACET_PATH, 4);
  }
}
