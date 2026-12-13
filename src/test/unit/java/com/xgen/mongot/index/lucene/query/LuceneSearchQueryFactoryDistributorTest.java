package com.xgen.mongot.index.lucene.query;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static com.xgen.mongot.index.lucene.query.util.BooleanComposer.filterClause;
import static com.xgen.mongot.index.lucene.query.util.BooleanComposer.shouldClause;
import static com.xgen.mongot.index.query.QueryOptimizationFlags.DEFAULT_OPTIONS;

import com.google.common.base.Ascii;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.Iterables;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.featureflag.Feature;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagConfig;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.analyzer.AnalyzerRegistry;
import com.xgen.mongot.index.analyzer.InvalidAnalyzerDefinitionException;
import com.xgen.mongot.index.analyzer.definition.AnalyzerDefinition;
import com.xgen.mongot.index.analyzer.definition.StockAnalyzerNames;
import com.xgen.mongot.index.analyzer.wrapper.LuceneAnalyzer;
import com.xgen.mongot.index.definition.DocumentFieldDefinition;
import com.xgen.mongot.index.definition.FieldDefinition;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.NumericFieldOptions.Representation;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.SortableNumberBetaV1FieldDefinition;
import com.xgen.mongot.index.definition.SynonymMappingDefinition;
import com.xgen.mongot.index.ingestion.BsonDocumentProcessor;
import com.xgen.mongot.index.lucene.document.DefaultIndexingPolicy;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.context.SearchQueryFactoryContext;
import com.xgen.mongot.index.lucene.query.custom.WrappedQuery;
import com.xgen.mongot.index.lucene.query.sort.EmbeddedScopedDoubleSort;
import com.xgen.mongot.index.lucene.query.sort.EmbeddedScopedLongSort;
import com.xgen.mongot.index.lucene.query.util.BooleanComposer;
import com.xgen.mongot.index.lucene.query.util.DisableBulkScorerQuery;
import com.xgen.mongot.index.lucene.query.util.SafeTermAutomatonQueryWrapper;
import com.xgen.mongot.index.lucene.query.util.WrappedToParentBlockJoinQuery;
import com.xgen.mongot.index.lucene.searcher.FieldToSortableTypesMapping;
import com.xgen.mongot.index.lucene.synonym.LuceneSynonymRegistry;
import com.xgen.mongot.index.lucene.util.LuceneDocumentIdEncoder;
import com.xgen.mongot.index.query.CollectorQuery;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.OperatorQuery;
import com.xgen.mongot.index.query.ReturnScope;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.SearchQueryParseOptions;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.index.query.operators.CompoundOperator;
import com.xgen.mongot.index.query.operators.InOperator;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.operators.QueryStringOperator;
import com.xgen.mongot.index.query.operators.SearchOperator;
import com.xgen.mongot.index.query.operators.TermOperator;
import com.xgen.mongot.index.query.operators.TextOperator;
import com.xgen.mongot.index.query.operators.value.NonNullValue;
import com.xgen.mongot.index.query.sort.EmbeddedSortScope;
import com.xgen.mongot.index.query.sort.NullEmptySortPosition;
import com.xgen.mongot.index.query.sort.SortBetaV1;
import com.xgen.mongot.index.query.sort.SortOrder;
import com.xgen.mongot.index.query.sort.SortSelector;
import com.xgen.mongot.index.query.sort.SortSpec;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.index.synonym.SynonymMapping;
import com.xgen.mongot.index.synonym.SynonymRegistry;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.mongot.util.FieldPath;
import com.xgen.testing.TestUtils;
import com.xgen.testing.mongot.index.analyzer.AnalyzerRegistryBuilder;
import com.xgen.testing.mongot.index.analyzer.definition.OverriddenBaseAnalyzerDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.DocumentFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.EmbeddedDocumentsFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.FieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.NumericFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.StringFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.SynonymMappingDefinitionBuilder;
import com.xgen.testing.mongot.index.lucene.synonym.SynonymRegistryBuilder;
import com.xgen.testing.mongot.index.path.string.StringPathBuilder;
import com.xgen.testing.mongot.index.query.QueryOptimizationFlagsBuilder;
import com.xgen.testing.mongot.index.query.operators.OperatorBuilder;
import com.xgen.testing.mongot.index.query.operators.TermOperatorBuilder;
import com.xgen.testing.mongot.index.query.scores.ScoreBuilder;
import com.xgen.testing.mongot.index.query.sort.SortFieldBuilder;
import com.xgen.testing.mongot.index.query.sort.SortSpecBuilder;
import com.xgen.testing.mongot.index.synonym.SynonymDocumentBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import java.io.IOException;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.index.MultiReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.sandbox.search.TokenStreamToTermAutomatonQuery;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.FuzzyQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LRUQueryCache;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MultiPhraseQuery;
import org.apache.lucene.search.PhraseQuery;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.RegexpQuery;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SynonymQuery;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;
import org.bson.types.ObjectId;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class LuceneSearchQueryFactoryDistributorTest {

  private static Directory directory;
  private static IndexWriter writer;

  /** set up an index. */
  @BeforeClass
  public static void setUp() throws IOException {
    TemporaryFolder temporaryFolder = TestUtils.getTempFolder();
    directory = new MMapDirectory(temporaryFolder.getRoot().toPath());
    writer = new IndexWriter(directory, new IndexWriterConfig());
    writer.commit();
  }

  @AfterClass
  public static void tearDown() throws IOException {
    writer.close();
    directory.close();
  }

  private AnalyzerRegistry getAnalyzerRegistry() throws InvalidAnalyzerDefinitionException {
    var analyzers = new ArrayList<AnalyzerDefinition>();
    for (String name :
        Arrays.asList("search", "index", "fieldAnalyzer", "fieldSearchAnalyzer", "multiAnalyzer")) {
      analyzers.add(
          OverriddenBaseAnalyzerDefinitionBuilder.builder()
              .baseAnalyzerName(StockAnalyzerNames.LUCENE_STANDARD.getName())
              .name(name)
              .build());
    }
    return AnalyzerRegistry.factory().create(analyzers, true);
  }

  private SearchIndexDefinitionBuilder baseIndexDefinitionBuilder() {
    var fieldWithAnalyzer =
        FieldDefinitionBuilder.builder()
            .document(DocumentFieldDefinitionBuilder.builder().build())
            .string(StringFieldDefinitionBuilder.builder().analyzerName("fieldAnalyzer").build())
            .build();

    var fieldWithSearchAnalyzer =
        FieldDefinitionBuilder.builder()
            .document(DocumentFieldDefinitionBuilder.builder().build())
            .string(
                StringFieldDefinitionBuilder.builder()
                    .analyzerName("fieldAnalyzer")
                    .searchAnalyzerName("fieldSearchAnalyzer")
                    .build())
            .build();

    var fieldWithMultiAnalyzer =
        FieldDefinitionBuilder.builder()
            .document(DocumentFieldDefinitionBuilder.builder().build())
            .string(
                StringFieldDefinitionBuilder.builder()
                    .analyzerName("fieldAnalyzer")
                    .multi(
                        "multi",
                        StringFieldDefinitionBuilder.builder()
                            .analyzerName("multiAnalyzer")
                            .build())
                    .build())
            .build();

    DocumentFieldDefinition mappings =
        DocumentFieldDefinitionBuilder.builder()
            .dynamic(true)
            .field("fieldWithAnalyzer", fieldWithAnalyzer)
            .field("fieldWithSearchAnalyzer", fieldWithSearchAnalyzer)
            .field("fieldWithMultiAnalyzer", fieldWithMultiAnalyzer)
            .build();

    return SearchIndexDefinitionBuilder.builder()
        .defaultMetadata()
        .mappings(mappings)
        .analyzerName("index")
        .searchAnalyzerName("search");
  }

  private SearchIndexDefinition getIndexDefinition(List<SynonymMappingDefinition> synonyms) {
    return baseIndexDefinitionBuilder().synonyms(synonyms).build();
  }

  @Test
  public void createQuery_emptyIndex_validatesStructuralAncestry() throws Exception {
    String line = "{type:'embeddedDocuments',dynamic:true}";
    String lot = "{type:'embeddedDocuments',dynamic:true}";
    String nested = "{type:'embeddedDocuments',fields:{lines:" + line + "}}";
    for (String mapping :
        List.of(
            "{lots:" + lot + ",'lots.lines':" + line + "}",
            "{lots:[" + lot + ",{type:'document',fields:{lines:" + line + "}}]}",
            "{lots:[" + nested + ",{type:'document',dynamic:true}]}")) {
      var document = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
      document.put("mappings", BsonDocument.parse("{fields:" + mapping + "}"));
      var factory =
          LuceneSearchQueryFactoryDistributor.create(
              SearchIndexDefinition.fromBson(document),
              IndexFormatVersion.CURRENT,
              AnalyzerRegistryBuilder.empty(),
              SynonymRegistryBuilder.empty(),
              queryMetrics(),
              false,
              FeatureFlags.withQueryFeaturesEnabled());
      var down =
          OperatorBuilder.hasAncestor()
              .ancestorPath("lots")
              .operator(OperatorBuilder.exists().path("lots.units").build())
              .build();
      var up =
          OperatorBuilder.embeddedDocument()
              .path("lots.lines")
              .operator(OperatorBuilder.exists().path("lots.lines.serial").build())
              .build();
      try (var reader = new MultiReader()) {
        var root = SingleQueryContext.createQueryRoot(reader);
        var lines = root.withEmbeddedRoot(FieldPath.parse("lots.lines"));
        var lots = root.withEmbeddedRoot(FieldPath.parse("lots"));
        if (mapping.contains(nested)) {
          assertThat(factory.createQuery(down, lines)).isNotNull();
          assertThat(factory.createQuery(up, lots)).isNotNull();
        } else {
          Assert.assertThrows(InvalidQueryException.class, () -> factory.createQuery(down, lines));
          Assert.assertThrows(InvalidQueryException.class, () -> factory.createQuery(up, lots));
        }
      }
    }
  }

  @Test
  public void createQuery_mergedBlocks_preservesBothJoinDirections() throws Exception {
    String line = "{type:'embeddedDocuments',storedSource:true,fields:{serial:{type:'number'}}}";
    var flags = FeatureFlags.withQueryFeaturesEnabled();
    for (boolean nested : List.of(false, true)) {
      String fields =
          nested
              ? "{lots:{type:'embeddedDocuments',storedSource:true,fields:{units:{type:'number'},lines:"
                  + line
                  + "}}}"
              : "{lots:{type:'embeddedDocuments',storedSource:true,fields:{units:{type:'number'}}},'lots.lines':"
                  + line
                  + "}";
      var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
      definition.put("mappings", BsonDocument.parse("{fields:" + fields + "}"));
      var index = SearchIndexDefinition.fromBson(definition);
      var factory =
          LuceneSearchQueryFactoryDistributor.create(
              index,
              IndexFormatVersion.CURRENT,
              AnalyzerRegistryBuilder.empty(),
              SynonymRegistryBuilder.empty(),
              queryMetrics(),
              false,
              flags);
      try (var analyzer = new KeywordAnalyzer();
          var dir = new ByteBuffersDirectory();
          var writer =
              new IndexWriter(
                  dir, new IndexWriterConfig(analyzer).setMergePolicy(new LogDocMergePolicy()))) {
        var policy =
            DefaultIndexingPolicy.create(
                analyzer,
                index.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
                new IndexMetricsUpdater.IndexingMetricsUpdater(
                    SearchIndex.mockMetricsFactory(), IndexDefinition.Type.SEARCH),
                flags);
        var documents =
            nested
                ? List.of(
                    "{_id:1,lots:[{units:1,lines:[{serial:10}]}]}",
                    "{_id:2,lots:[{units:8,lines:[{serial:20}]}]}")
                : List.of("{_id:1,'lots.lines':[{serial:10}]}", "{_id:2,lots:[{units:8}]}");
        for (String json : documents) {
          var source = BsonDocument.parse(json);
          var builder =
              policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(source.get("_id")));
          BsonDocumentProcessor.process(BsonUtils.documentToRaw(source), builder);
          writer.addDocuments(builder.buildBlock());
          writer.commit();
        }
        for (int segments : List.of(2, 1)) {
          if (segments == 1) {
            writer.forceMerge(1);
          }
          try (var reader = DirectoryReader.open(writer)) {
            assertThat(reader.leaves()).hasSize(segments);
            var searcher = new IndexSearcher(reader);
            for (boolean computed : List.of(false, true)) {
              String parentKey = computed ? "lots.rank" : "lots.units";
              String childKey = computed ? "lots.lines.rank" : "lots.lines.serial";
              var down =
                  BsonDocument.parse(
                      "{returnScope:{path:'lots.lines'},hasAncestor:{ancestorPath:'lots',operator:{equals:{path:'"
                          + parentKey
                          + "',value:8}}}}");
              var up =
                  BsonDocument.parse(
                      "{returnScope:{path:'lots'},embeddedDocument:{path:'lots.lines',operator:{equals:{path:'"
                          + childKey
                          + "',value:10}}}}");
              if (computed) {
                down.put("computedFields", BsonDocument.parse("{'lots.rank':'$lots.units'}"));
                up.put(
                    "computedFields",
                    BsonDocument.parse("{'lots.lines.rank':'$lots.lines.serial'}"));
              }
              assertJoinedSource(nested, index, searcher, factory, down, "serial", 20);
              assertJoinedSource(nested, index, searcher, factory, up, "units", 1);
            }
          }
        }
      }
    }
  }

  @Test
  public void createQuery_thresholdConfirmsOnlySelectedBlocksAcrossMerge() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("storedSource", BsonBoolean.TRUE);
    definition.put(
        "mappings",
        BsonDocument.parse(
            "{fields:{open:{type:'boolean'},qty:{type:'number'},mark:{type:'number'},lots:{type:'embeddedDocuments',"
                + "storedSource:true,fields:{qty:{type:'number'},mark:{type:'number'},"
                + "rows:{type:'embeddedDocuments',storedSource:true,fields:{qty:{type:'number'}}}}}}}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var flags = FeatureFlags.withQueryFeaturesEnabled();
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            flags);
    try (var analyzer = new KeywordAnalyzer();
        var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(
                dir, new IndexWriterConfig(analyzer).setMergePolicy(new LogDocMergePolicy()))) {
      var policy =
          DefaultIndexingPolicy.create(
              analyzer,
              index.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
              new IndexMetricsUpdater.IndexingMetricsUpdater(
                  SearchIndex.mockMetricsFactory(), IndexDefinition.Type.SEARCH),
              flags);
      for (String json :
          List.of(
              "{_id:1,open:true,qty:40,mark:1,lots:[{qty:40,mark:1,rows:[{qty:40}]}]}",
              "{_id:2,open:false,qty:0,mark:0,lots:[{qty:0,mark:0,rows:[{qty:0}]}]}",
              "{_id:4,open:true,qty:0,mark:0,lots:[{qty:0,mark:0,rows:[{qty:0}]}]}",
              "{_id:3,open:true,qty:5,mark:8,lots:[{qty:5,mark:8,rows:[{qty:5}]}]}")) {
        var source = BsonDocument.parse(json);
        var block =
            policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(source.get("_id")));
        BsonDocumentProcessor.process(BsonUtils.documentToRaw(source), block);
        writer.addDocuments(block.buildBlock());
        if (source.getInt32("_id").getValue() != 4) writer.commit();
      }
      writer.deleteDocuments(
          LuceneDocumentIdEncoder.documentIdTerm(
              LuceneDocumentIdEncoder.encodeDocumentId(new org.bson.BsonInt32(4))));
      writer.commit();
      for (int segments : List.of(3, 1)) {
        if (segments == 1) writer.forceMerge(1);
        try (var reader = DirectoryReader.open(writer)) {
          assertThat(reader.leaves()).hasSize(segments);
          var searcher = new IndexSearcher(reader);
          for (boolean prune : List.of(false, true)) {
            for (boolean memo : List.of(false, true)) {
              String gate = "{equals:{path:'open',value:true}}";
              String root = threshold("");
              String child = threshold("lots.");
              var prohibited =
                  computedQuery(
                      "{compound:{filter:[" + gate + "],mustNot:[" + root + "]}}",
                      index,
                      reader,
                      factory,
                      prune,
                      memo);
              assertThat(searcher.count(prohibited)).isEqualTo(1);
              assertThat(searcher.search(prohibited, 3).scoreDocs).hasLength(1);
              var optional =
                  computedQuery(
                      "{compound:{filter:[" + gate + "],should:[" + root + "]}}",
                      index,
                      reader,
                      factory,
                      prune,
                      memo);
              assertThat(searcher.count(optional)).isEqualTo(2);
              var ranked = searcher.search(optional, 3).scoreDocs;
              assertThat(ranked).hasLength(2);
              assertThat(ranked[0].score).isEqualTo(3f);
              assertThat(ranked[1].score).isEqualTo(0f);
              assertScopedThresholdSort(
                  gate, child, "lots.qty", 5d, index, searcher, factory, prune, memo);
              assertScopedThresholdSort(
                  gate, child, "lots.a", 8d, index, searcher, factory, prune, memo);
              for (String body :
                  List.of(
                      "{compound:{filter:[" + gate + "],must:[" + root + "]}}",
                      "{compound:{filter:["
                          + gate
                          + "],must:[{embeddedDocument:{path:'lots',operator:"
                          + child
                          + "}}]}}",
                      "{returnScope:{path:'lots'},compound:{filter:[{hasRoot:{operator:"
                          + gate
                          + "}}],must:[{hasRoot:{operator:"
                          + root
                          + "}}]}}",
                      "{returnScope:{path:'lots.rows'},compound:{filter:[{hasRoot:{operator:"
                          + gate
                          + "}}],must:[{hasAncestor:{ancestorPath:'lots',operator:"
                          + child
                          + "}}]}}")) {
                assertThresholdHit(body, index, searcher, factory, prune, memo);
              }
            }
          }
        }
      }
    }
  }

  private static void assertThresholdHit(
      String body,
      SearchIndexDefinition index,
      IndexSearcher searcher,
      LuceneSearchQueryFactoryDistributor factory,
      boolean prune,
      boolean memo)
      throws Exception {
    var reader = searcher.getIndexReader();
    var query = computedQuery(body, index, reader, factory, prune, memo);
    assertThat(searcher.count(query)).isEqualTo(1);
    var hits = searcher.search(query, 3).scoreDocs;
    assertThat(hits).hasLength(1);
    var control = BsonDocument.parse(body.replaceAll("([.'])(a|b|c)'", "$1mark'"));
    control.put("returnStoredSource", BsonBoolean.TRUE);
    var physical =
        (OperatorQuery)
            SearchQuery.fromBson(
                control, DEFAULT_OPTIONS, new SearchQueryParseOptions(false, false, true, false));
    var equivalent =
        factory.createQuery(
            physical.operator(), reader, physical.returnScope(), DEFAULT_OPTIONS, Optional.empty());
    var oracle = searcher.search(equivalent, 3).scoreDocs;
    assertThat(oracle).hasLength(1);
    assertThat(hits[0].doc).isEqualTo(oracle[0].doc);
    assertThat(hits[0].score).isEqualTo(oracle[0].score);
    var stored = searcher.storedFields().document(hits[0].doc);
    assertThat(LuceneDocumentIdEncoder.documentIdFromLuceneDocument(stored).asInt32().getValue())
        .isEqualTo(3);
    var bytes = stored.getBinaryValue(FieldName.StaticField.STORED_SOURCE.getLuceneFieldName());
    assertThat(
            new RawBsonDocument(bytes.bytes, bytes.offset, bytes.length).getInt32("qty").getValue())
        .isEqualTo(5);
    assertThat(
            searcher
                .explain(ScoreDetailsWrappedQuery.wrap(query), hits[0].doc)
                .getValue()
                .floatValue())
        .isEqualTo(hits[0].score);
    var invalid =
        computedQuery(
            body.replace("value:true", "value:false"), index, reader, factory, prune, memo);
    Assert.assertThrows(ComputedFields.EvaluationException.class, () -> searcher.count(invalid));
  }

  private static void assertScopedThresholdSort(
      String gate,
      String child,
      String key,
      double expectedKey,
      SearchIndexDefinition index,
      IndexSearcher searcher,
      LuceneSearchQueryFactoryDistributor factory,
      boolean prune,
      boolean memo)
      throws Exception {
    var reader = searcher.getIndexReader();

    var stage = thresholdStage(gate);
    stage.put(
        "sort",
        BsonDocument.parse(
            "{'" + key + "':{order:1,embeddedDocument:{path:'lots',operator:" + child + "}}}"));
    var parsed =
        (OperatorQuery)
            SearchQuery.fromBson(
                stage, DEFAULT_OPTIONS, new SearchQueryParseOptions(false, false, true, true));
    var binding = new ComputedBinding(parsed.computedFields().orElseThrow(), index, prune, memo);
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
                Optional.of(binding))
            .orElseThrow();
    var parents =
        factory.createQuery(
            parsed.operator(),
            reader,
            parsed.returnScope(),
            DEFAULT_OPTIONS,
            Optional.empty(),
            Optional.of(binding));
    var sorted = searcher.search(parents, 3, sort, true).scoreDocs;
    assertThat(sorted).hasLength(2);
    var first = (FieldDoc) sorted[0];
    var last = (FieldDoc) sorted[1];
    assertThat(first.fields[0]).isEqualTo(BsonUtils.MIN_KEY);
    assertThat(((BsonValue) last.fields[0]).asNumber().doubleValue()).isEqualTo(expectedKey);
    assertThat(last.score).isEqualTo(searcher.explain(parents, last.doc).getValue().floatValue());
  }

  private static String threshold(String prefix) {
    return "{compound:{minimumShouldMatch:2,should:[{range:{path:'"
        + prefix
        + "a',gt:2}},{range:{path:'"
        + prefix
        + "b',gt:3}},{range:{path:'"
        + prefix
        + "c',gt:4}}]}}";
  }

  private static Query computedQuery(
      String json,
      SearchIndexDefinition index,
      IndexReader reader,
      LuceneSearchQueryFactoryDistributor factory,
      boolean prune,
      boolean memo)
      throws Exception {
    return translateComputed(thresholdStage(json), index, reader, factory, prune, memo);
  }

  private static BsonDocument thresholdStage(String json) {
    var body = BsonDocument.parse(json);
    var declarations = new BsonDocument();
    for (String prefix : List.of("", "lots.")) {
      for (String name : List.of("a", "b", "c")) {
        declarations.put(prefix + name, BsonDocument.parse("{$divide:[40,'$" + prefix + "qty']}"));
      }
    }
    body.put("computedFields", declarations);
    body.put("returnStoredSource", BsonBoolean.TRUE);
    return body;
  }

  private static Query translateComputed(
      BsonDocument body,
      SearchIndexDefinition index,
      IndexReader reader,
      LuceneSearchQueryFactoryDistributor factory,
      boolean prune,
      boolean memo)
      throws Exception {
    var parsed =
        (OperatorQuery)
            SearchQuery.fromBson(
                body, DEFAULT_OPTIONS, new SearchQueryParseOptions(false, false, true, true));
    return factory.createQuery(
        parsed.operator(),
        reader,
        parsed.returnScope(),
        DEFAULT_OPTIONS,
        Optional.empty(),
        Optional.of(
            new ComputedBinding(parsed.computedFields().orElseThrow(), index, prune, memo)));
  }

  @Test
  public void createQuery_singleTokenPredicate_stopsAtFirstMatchingValue() throws Exception {
    var stage =
        BsonDocument.parse(
            "{equals:{path:'f0',value:true},computedFields:{f0:{$eq:['$labels','z0']}}}");

    assertTokenQuery(stage, 1, 1, 129);
  }

  @Test
  public void createQuery_repeatedTokenPredicate_scoresEachClauseWithOneScan() throws Exception {
    var clause = BsonDocument.parse("{equals:{path:'f0',value:true}}");
    var stage =
        BsonDocument.parse("{computedFields:{f0:{$eq:['$labels','z0']}}}")
            .append(
                "compound",
                new BsonDocument("should", new BsonArray(Collections.nCopies(32, clause))));

    assertTokenQuery(stage, 32, 1, 129);
  }

  @Test
  public void createQuery_unusedTokenDeclarations_skipTheirDictionaryLookups() throws Exception {
    var fields = tokenDeclarations(i -> "z" + i);
    var stage =
        BsonDocument.parse("{equals:{path:'f0',value:true}}").append("computedFields", fields);

    assertTokenQuery(stage, 1, 1, 129);
  }

  @Test
  public void createQuery_distinctTokenPredicates_shareNormalizedTermsAcrossScorers()
      throws Exception {
    var stage = tokenClauses(i -> (i % 2 == 0 ? "Z" : "z") + (15 - i / 2));

    assertTokenQuery(stage, 32, 16, 144);
  }

  @Test
  public void createQuery_absentTokenPredicates_skipDocumentOrdinals() throws Exception {
    var stage = tokenClauses(i -> "absent");

    withTokenQuery(
        stage,
        (reader, searcher, query, sort) -> {
          var hits = searcher.search(query, 2).scoreDocs;

          assertThat(hits).isEmpty();
          assertTokenWork(reader.snapshot(), 1, 1, 0);
        });
  }

  @Test
  public void createQuery_manyLiteralsOnLongPath_sharesOnePhysicalNameAndLookup() throws Exception {
    String path = "a".repeat(4096);
    var definition = tokenDefinition(path);
    var factory = tokenFactory(definition);
    var choices = new BsonArray();
    IntStream.range(0, 500)
        .forEach(i -> choices.add(tokenEquals(path, String.format(Locale.ROOT, "%04d", i))));
    var stage =
        BsonDocument.parse("{equals:{path:'matched',value:true}}")
            .append(
                "computedFields", new BsonDocument("matched", new BsonDocument("$or", choices)));
    var parsed =
        (OperatorQuery)
            SearchQuery.fromBson(
                BsonUtils.documentToRaw(stage),
                DEFAULT_OPTIONS,
                new SearchQueryParseOptions(false, false, true, true));
    var binding = factory.bindComputed(parsed.computedFields().orElseThrow(), true, true);
    // Even the matching rows need to visit the last alternative.
    var rows =
        IntStream.range(0, 1000)
            .mapToObj(i -> new BsonDocument(path, new BsonString(i % 50 == 0 ? "0499" : "actual")))
            .toList();
    try (var dir = new ByteBuffersDirectory()) {
      writeTokenRows(dir, definition, rows);
      try (var reader = DirectoryReader.open(dir)) {
        assertThat(reader.leaves()).hasSize(1);
        var physical =
            FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse(path), Optional.empty());
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader(), physical);
        var searcher = new IndexSearcher(leaf);
        var query =
            factory.createQuery(
                parsed.operator(),
                leaf,
                parsed.returnScope(),
                DEFAULT_OPTIONS,
                Optional.empty(),
                Optional.of(binding));

        var hits = searcher.search(query, 1000).scoreDocs;
        var afterSearch = leaf.snapshot();
        int count = searcher.count(query);
        var terms = binding.tokenTerms("matched").values();
        var field = terms.iterator().next().field();

        assertThat(Arrays.stream(hits).map(hit -> hit.doc).toList())
            .containsExactlyElementsIn(IntStream.range(0, 20).map(i -> i * 50).boxed().toList())
            .inOrder();
        assertThat(Arrays.stream(hits).map(hit -> hit.score).distinct().toList())
            .containsExactly(1f);
        assertThat(afterSearch.opens()).isEqualTo(0);
        assertThat(afterSearch.dictionaries()).isEqualTo(1);
        assertThat(afterSearch.seeks()).isEqualTo(500);
        assertThat(afterSearch.postings()).isEqualTo(1);
        assertThat(count).isEqualTo(20);
        assertThat(terms.stream().distinct().count()).isEqualTo(500);
        assertThat(field).isEqualTo(physical);
        terms.forEach(term -> assertThat(term.field()).isSameInstanceAs(field));
      }
    }
  }

  @Test
  public void createQuery_collidingTokenPaths_preservesIndependentWorkerColumns() throws Exception {
    String prefix = "a".repeat(4094);
    String first = prefix + "Aa";
    String second = prefix + "BB";
    var definition = tokenDefinition(first, second);
    var factory = tokenFactory(definition);
    var declarations =
        new BsonDocument("left", tokenEquals(first, "US"))
            .append("right", tokenEquals(second, "us"));
    var fields = ComputedFields.parse(BsonUtils.documentToRaw(declarations));
    var binding = factory.bindComputed(fields, true, true);
    var left = tokenTerm(binding, fields, "left");
    var right = tokenTerm(binding, fields, "right");
    assertThat(left.field()).isNotEqualTo(right.field());
    assertThat(left.field().hashCode()).isEqualTo(right.field().hashCode());
    assertThat(left.bytes()).isEqualTo(right.bytes());
    var us = new BsonString("Us");
    var rows =
        List.of(
            new BsonDocument(),
            new BsonDocument(first, us),
            new BsonDocument(second, us),
            new BsonDocument(first, us).append(second, us));
    try (var dir = new ByteBuffersDirectory()) {
      writeTokenRows(dir, definition, rows);
      try (var reader = DirectoryReader.open(dir)) {
        assertThat(reader.leaves()).hasSize(1);
        var searcher = new IndexSearcher(reader);
        var worker = binding.currentWorker();

        var leftIds = tokenHits(factory, binding, searcher, "left");
        var rightIds = tokenHits(factory, binding, searcher, "right");
        var leftColumn = worker.cachedColumn(left.field());
        var rightColumn = worker.cachedColumn(right.field());

        assertThat(leftIds).containsExactly(1, 3).inOrder();
        assertThat(rightIds).containsExactly(2, 3).inOrder();
        assertThat(leftColumn).isNotNull();
        assertThat(rightColumn).isNotNull();
        assertThat(leftColumn).isNotSameInstanceAs(rightColumn);
        // A value-keyed map still compares long prefixes when different names have equal hashes.
        assertThat(worker.cachedColumn(new String(left.field().toCharArray()))).isNull();
        assertThat(worker.cachedColumn(new String(right.field().toCharArray()))).isNull();
      }
    }
  }

  @Test
  public void createQuery_failedLateTokenSeek_reopensOnlyTheAffectedColumn() throws Exception {
    var definition = tokenDefinition("Aa", "BB");
    var factory = tokenFactory(definition);
    var declarations =
        new BsonDocument("left", tokenEquals("Aa", "US"))
            .append("right", tokenEquals("BB", "US"))
            .append("alias", tokenEquals("BB", "us"))
            .append("late", tokenEquals("BB", "CA"));
    var fields = ComputedFields.parse(BsonUtils.documentToRaw(declarations));
    var binding = factory.bindComputed(fields, true, true);
    var left = tokenTerm(binding, fields, "left").field();
    var right = tokenTerm(binding, fields, "right").field();
    var rows = List.of(BsonDocument.parse("{Aa:'US',BB:'CA'}"), BsonDocument.parse("{BB:'US'}"));
    try (var dir = new ByteBuffersDirectory()) {
      writeTokenRows(dir, definition, rows);
      try (var reader = DirectoryReader.open(dir)) {
        var leaf =
            new CountingTokenReader(reader.leaves().getFirst().reader(), List.of(left, right));
        var searcher = new IndexSearcher(leaf);
        var worker = binding.currentWorker();

        var leftIds = tokenHits(factory, binding, searcher, "left");
        var rightIds = tokenHits(factory, binding, searcher, "right");
        var healthy = worker.cachedColumn(left);
        var original = worker.cachedColumn(right);
        var warmed = leaf.snapshot();

        leaf.failNextSeek();
        var failure =
            Assert.assertThrows(
                IOException.class, () -> tokenHits(factory, binding, searcher, "late"));
        var leftAfterFailure = worker.cachedColumn(left);
        var rightAfterFailure = worker.cachedColumn(right);
        var afterFailure = leaf.snapshot();
        var aliasIds = tokenHits(factory, binding, searcher, "alias");
        var afterAlias = leaf.snapshot();
        var reopened = worker.cachedColumn(right);
        var lateIds = tokenHits(factory, binding, searcher, "late");
        var afterLate = leaf.snapshot();
        var retriedLeft = tokenHits(factory, binding, searcher, "left");

        assertThat(leftIds).containsExactly(0);
        assertThat(rightIds).containsExactly(1);
        assertThat(healthy).isNotNull();
        assertThat(original).isNotNull();
        assertThat(warmed.seeks()).isEqualTo(2);
        assertThat(failure).hasMessageThat().isEqualTo("failed after token seek");
        assertThat(rightAfterFailure).isNull();
        assertThat(leftAfterFailure).isSameInstanceAs(healthy);
        assertThat(afterFailure.seeks()).isEqualTo(3);
        assertThat(afterFailure.postings()).isEqualTo(warmed.postings());
        // The alias must recover US and CA together, before the next query asks for CA.
        assertThat(aliasIds).containsExactly(1);
        assertThat(reopened).isNotNull();
        assertThat(reopened).isNotSameInstanceAs(original);
        assertThat(afterAlias.seeks()).isEqualTo(5);
        assertThat(afterAlias.dictionaries()).isEqualTo(afterFailure.dictionaries() + 1);
        assertThat(afterAlias.postings()).isEqualTo(afterFailure.postings() + 2);
        assertThat(lateIds).containsExactly(0);
        assertThat(afterLate).isEqualTo(afterAlias);
        assertThat(retriedLeft).containsExactly(0);
        assertThat(worker.cachedColumn(right)).isSameInstanceAs(reopened);
        assertThat(worker.cachedColumn(left)).isSameInstanceAs(healthy);
        // Rewinding the healthy column can restart postings without another full seek.
        assertThat(leaf.seeks).isEqualTo(5);
      }
    }
  }

  @Test
  public void createQuery_retryMissingToken_resolvesMatchingAliasInTheSameBatch() throws Exception {
    var definition = tokenDefinition("country");
    var factory = tokenFactory(definition);
    var declarations =
        new BsonDocument("original", tokenEquals("country", "US"))
            .append("alias", tokenEquals("country", "us"))
            .append("missing", tokenEquals("country", "MX"));
    var fields = ComputedFields.parse(BsonUtils.documentToRaw(declarations));
    var binding = factory.bindComputed(fields, true, true);
    var column = tokenTerm(binding, fields, "original").field();
    // MX sorts between two indexed terms, so the failed seek is an in-range miss.
    var rows = List.of(BsonDocument.parse("{country:'CA'}"), BsonDocument.parse("{country:'US'}"));
    try (var dir = new ByteBuffersDirectory()) {
      writeTokenRows(dir, definition, rows);
      try (var reader = DirectoryReader.open(dir)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader(), column);
        var searcher = new IndexSearcher(leaf);
        var worker = binding.currentWorker();

        var original = tokenHits(factory, binding, searcher, "original");
        var warmed = leaf.snapshot();

        leaf.failNextSeek();
        var failure =
            Assert.assertThrows(
                IOException.class, () -> tokenHits(factory, binding, searcher, "missing"));
        var afterFailure = leaf.snapshot();
        var evicted = worker.cachedColumn(column);
        var missing = tokenHits(factory, binding, searcher, "missing");
        var afterRetry = leaf.snapshot();
        var recovered = worker.cachedColumn(column);
        var alias = tokenHits(factory, binding, searcher, "alias");
        var repeatedMiss = tokenHits(factory, binding, searcher, "missing");

        assertThat(original).containsExactly(1);
        assertThat(warmed.seeks()).isEqualTo(1);
        assertThat(failure).hasMessageThat().isEqualTo("failed after token seek");
        assertThat(afterFailure.seeks()).isEqualTo(2);
        assertThat(afterFailure.postings()).isEqualTo(warmed.postings());
        assertThat(evicted).isNull();
        assertThat(missing).isEmpty();
        assertThat(recovered).isNotNull();
        assertThat(afterRetry.seeks()).isEqualTo(4);
        assertThat(afterRetry.dictionaries()).isEqualTo(afterFailure.dictionaries() + 1);
        assertThat(afterRetry.postings()).isEqualTo(afterFailure.postings() + 1);
        assertThat(alias).containsExactly(1);
        assertThat(repeatedMiss).isEmpty();
        assertThat(worker.cachedColumn(column)).isSameInstanceAs(recovered);
        assertThat(leaf.snapshot()).isEqualTo(afterRetry);
      }
    }
  }

  private static Term tokenTerm(ComputedBinding binding, ComputedFields fields, String name) {
    var match = Iterables.getOnlyElement(fields.tokenMatches(name));
    return binding.tokenTerms(name).get(match);
  }

  private static List<Integer> tokenHits(
      LuceneSearchQueryFactoryDistributor factory,
      ComputedBinding binding,
      IndexSearcher searcher,
      String name)
      throws Exception {
    var query =
        factory.createQuery(
            OperatorBuilder.equals().path(name).value(true).build(),
            searcher.getIndexReader(),
            Optional.empty(),
            DEFAULT_OPTIONS,
            Optional.empty(),
            Optional.of(binding));
    return Arrays.stream(searcher.search(query, 4).scoreDocs).map(hit -> hit.doc).toList();
  }

  private static BsonDocument tokenEquals(String path, String literal) {
    return new BsonDocument(
        "$eq", new BsonArray(List.of(new BsonString("$" + path), new BsonString(literal))));
  }

  private static BsonDocument tokenDefinition(String... paths) {
    var fields = new BsonDocument();
    for (String path : paths) {
      fields.put(path, BsonDocument.parse("{type:'token',normalizer:'lowercase'}"));
    }
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("mappings", new BsonDocument("fields", fields));
    return definition;
  }

  private static void writeTokenRows(
      Directory dir, BsonDocument definition, List<BsonDocument> rows) throws Exception {
    var index = SearchIndexDefinition.fromBson(definition);
    try (var analyzer = LuceneAnalyzer.indexAnalyzer(index, AnalyzerRegistryBuilder.empty());
        var writer = new IndexWriter(dir, new IndexWriterConfig(analyzer))) {
      var policy =
          DefaultIndexingPolicy.create(
              analyzer,
              index.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
              new IndexMetricsUpdater.IndexingMetricsUpdater(
                  SearchIndex.mockMetricsFactory(), IndexDefinition.Type.SEARCH),
              FeatureFlags.withQueryFeaturesEnabled());
      for (int i = 0; i < rows.size(); i++) {
        var id = new BsonInt32(i);
        var source = new BsonDocument("_id", id);
        source.putAll(rows.get(i));
        var block = policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(id));
        BsonDocumentProcessor.process(BsonUtils.documentToRaw(source), block);
        writer.addDocuments(block.buildBlock());
      }
    }
  }

  @Test
  public void createQuery_manyTokenColumnsWithAbsentTerms_boundsDictionaryReaders()
      throws Exception {
    assertTokenColumns(500, "missing", 0);
  }

  @Test
  public void createQuery_manyTokenColumnsWithHits_boundsDictionaryReaders() throws Exception {
    assertTokenColumns(500, "match", 500);
  }

  @Test
  public void createQuery_singleTokenColumnWithHits_boundsDictionaryReaders() throws Exception {
    assertTokenColumns(1, "match", 1);
  }

  private static void assertTokenColumns(int columns, String literal, int present)
      throws Exception {
    var mappings = new BsonDocument();
    var choices = new BsonArray();
    var first = new Document();
    var lastColumnOnly = new Document();
    var all = new Document();
    for (int i = 0; i < columns; i++) {
      String name = "label" + i;
      mappings.put(name, BsonDocument.parse("{type:'token'}"));
      choices.add(BsonDocument.parse("{$eq:['$" + name + "','" + literal + "']}"));
      var field =
          FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse(name), Optional.empty());
      // Seek between real values, so a miss must consult the dictionary too.
      addToken(first, field, "a".repeat(8000), true);
      addToken(first, field, "z", true);
      addToken(all, field, "match", true);
      if (i == columns - 1) {
        addToken(lastColumnOnly, field, "match", true);
      }
    }
    var stage =
        BsonDocument.parse("{equals:{path:'matched',value:false}}")
            .append(
                "computedFields", new BsonDocument("matched", new BsonDocument("$or", choices)));
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("mappings", new BsonDocument("fields", mappings));
    var factory = tokenFactory(definition);
    var parsed =
        (OperatorQuery)
            SearchQuery.fromBson(
                stage, DEFAULT_OPTIONS, new SearchQueryParseOptions(false, false, true, true));
    var binding = factory.bindComputed(parsed.computedFields().orElseThrow(), true, true);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(first);
      writer.addDocument(lastColumnOnly);
      writer.addDocument(all);
      writer.addDocument(new Document());
      try (var reader = DirectoryReader.open(writer)) {
        assertThat(reader.leaves()).hasSize(1);
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var searcher = new IndexSearcher(leaf);
        var query =
            factory.createQuery(
                parsed.operator(),
                leaf,
                parsed.returnScope(),
                DEFAULT_OPTIONS,
                Optional.empty(),
                Optional.of(binding));

        var expected = present == 0 ? List.of(0, 1, 2, 3) : List.of(0, 3);

        var hits = searcher.search(query, 4).scoreDocs;
        var afterSearch = leaf.snapshot();
        int count = searcher.count(query);

        assertThat(Arrays.stream(hits).map(hit -> hit.doc).toList())
            .containsExactlyElementsIn(expected)
            .inOrder();
        assertThat(hits[0].score).isEqualTo(1f);
        assertThat(afterSearch.opens()).isEqualTo(0);
        assertThat(afterSearch.seeks()).isEqualTo(columns);
        assertThat(afterSearch.dictionaries()).isEqualTo(columns);
        assertThat(afterSearch.postings()).isEqualTo(present);
        assertThat(count).isEqualTo(expected.size());
        assertThat(leaf.opens).isEqualTo(0);
        assertThat(leaf.seeks).isAtMost(2 * columns);
        assertThat(leaf.postings).isAtMost(2 * present);
      }
    }
  }

  private static void addToken(Document doc, String field, String token, boolean indexed) {
    doc.add(new SortedSetDocValuesField(field, new BytesRef(token)));
    if (indexed) {
      doc.add(new StringField(field, token, Field.Store.NO));
    }
  }

  @Test
  public void createSort_computedTokenKeys_shareReaderWithPredicateAcrossPages() throws Exception {
    withTokenQuery(
        tokenSortStage(),
        (reader, searcher, query, sort) -> {
          var first = searcher.search(query, 1, sort.orElseThrow()).scoreDocs;
          var afterFirst = reader.snapshot();
          var next = searcher.searchAfter(first[0], query, 1, sort.orElseThrow()).scoreDocs;
          var afterNext = reader.snapshot();

          assertThat(first).hasLength(1);
          assertThat(first[0].doc).isEqualTo(1);
          assertThat(((FieldDoc) first[0]).fields)
              .asList()
              .containsExactlyElementsIn(Collections.nCopies(16, new BsonInt64(1)));
          assertTokenWork(afterFirst, 1, 16, 144);
          assertThat(next).hasLength(1);
          assertThat(next[0].doc).isEqualTo(0);
          assertThat(((FieldDoc) next[0]).fields)
              .asList()
              .containsExactlyElementsIn(Collections.nCopies(16, new BsonInt64(0)));
          assertTokenWork(afterNext, 2, 32, 288);
        });
  }

  private static BsonDocument tokenSortStage() {
    var fields = new BsonDocument();
    var keys = new BsonDocument();
    for (int i = 0; i < 16; i++) {
      fields.put("k" + i, BsonDocument.parse("{$cond:[{$eq:['$labels','z" + i + "']},1,0]}"));
      keys.put("k" + i, new BsonInt32(-1));
    }
    return BsonDocument.parse("{exists:{path:'k0'}}")
        .append("computedFields", fields)
        .append("sort", keys);
  }

  private static BsonDocument tokenDeclarations(IntFunction<String> literal) {
    var fields = new BsonDocument();
    for (int i = 0; i < 32; i++) {
      fields.put("f" + i, BsonDocument.parse("{$eq:['$labels','" + literal.apply(i) + "']}"));
    }
    return fields;
  }

  private static BsonDocument tokenClauses(IntFunction<String> literal) {
    var clauses = new BsonArray();
    for (int i = 0; i < 32; i++) {
      clauses.add(BsonDocument.parse("{equals:{path:'f" + i + "',value:true}}"));
    }
    return new BsonDocument("compound", new BsonDocument("should", clauses))
        .append("computedFields", tokenDeclarations(literal));
  }

  private static void assertTokenQuery(BsonDocument stage, float score, int terms, int visits)
      throws Exception {
    withTokenQuery(
        stage,
        (reader, searcher, query, sort) -> {
          var hits = searcher.search(query, 2).scoreDocs;
          var afterSearch = reader.snapshot();
          int count = searcher.count(query);
          var afterCount = reader.snapshot();

          assertThat(hits).hasLength(1);
          assertThat(hits[0].doc).isEqualTo(1);
          assertThat(hits[0].score).isEqualTo(score);
          assertTokenWork(afterSearch, 1, terms, visits);
          assertThat(count).isEqualTo(1);
          assertTokenWork(afterCount, 2, 2 * terms, 2 * visits);
        });
  }

  private static void assertTokenWork(
      CountingTokenReader.Work actual, int opens, int lookups, int visits) {
    var work = assertWithMessage("Token work across consumers %s", actual);
    work.that(actual.opens()).isAtMost(opens);
    work.that(actual.lookups() + actual.seeks()).isAtMost(lookups);
    work.that(actual.dictionaries()).isAtMost(opens * 2);
    work.that(actual.postings()).isAtMost(lookups);
    work.that(actual.visits()).isAtMost(visits);
  }

  @FunctionalInterface
  private interface TokenCheck {
    void run(CountingTokenReader reader, IndexSearcher searcher, Query query, Optional<Sort> sort)
        throws Exception;
  }

  private static LuceneSearchQueryFactoryDistributor tokenFactory(BsonDocument definition)
      throws Exception {
    return LuceneSearchQueryFactoryDistributor.create(
        SearchIndexDefinition.fromBson(definition),
        IndexFormatVersion.CURRENT,
        AnalyzerRegistryBuilder.empty(),
        SynonymRegistryBuilder.empty(),
        queryMetrics(),
        false,
        FeatureFlags.withQueryFeaturesEnabled());
  }

  private static void withTokenQuery(BsonDocument stage, TokenCheck check) throws Exception {
    withTokenQuery(stage, false, check);
    withTokenQuery(stage, true, check);
  }

  private static void withTokenQuery(BsonDocument stage, boolean indexed, TokenCheck check)
      throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings", BsonDocument.parse("{fields:{labels:{type:'token',normalizer:'lowercase'}}}"));
    var factory = tokenFactory(definition);
    var parsed =
        (OperatorQuery)
            SearchQuery.fromBson(
                stage, DEFAULT_OPTIONS, new SearchQueryParseOptions(false, false, true, true));
    var binding =
        Optional.of(factory.bindComputed(parsed.computedFields().orElseThrow(), true, true));
    var field =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("labels"), Optional.empty());
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      // Long labels make each duplicate dictionary buffer expensive, even on an absent term.
      var first = new Document();
      for (int i = 0; i < 128; i++) {
        addToken(first, field, "a" + i + "x".repeat(7996), indexed);
      }
      var second = new Document();
      for (int i = 0; i < 16; i++) {
        addToken(second, field, "z" + i, indexed);
      }
      writer.addDocument(first);
      writer.addDocument(second);
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var searcher = new IndexSearcher(leaf);
        var query =
            factory.createQuery(
                parsed.operator(),
                leaf,
                parsed.returnScope(),
                DEFAULT_OPTIONS,
                Optional.empty(),
                binding);
        var sort =
            factory.createSort(
                parsed.sortSpec(),
                Optional.empty(),
                FieldToSortableTypesMapping.create(leaf),
                parsed.returnScope(),
                DEFAULT_OPTIONS,
                Optional.empty(),
                false,
                leaf,
                true,
                binding);
        check.run(leaf, searcher, query, sort);
      }
    }
  }

  @Test
  public void numericRangeOrderingFollowsTheResolvedDocumentScope() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            "{fields:{'items.v':{type:'number'},items:{type:'embeddedDocuments',fields:{v:{type:'number'},other:{type:'number'}}}}}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var flags = FeatureFlags.withQueryFeaturesEnabled();
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            flags);
    try (var analyzer = new KeywordAnalyzer();
        var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig(analyzer))) {
      var policy =
          DefaultIndexingPolicy.create(
              analyzer,
              index.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
              new IndexMetricsUpdater.IndexingMetricsUpdater(
                  SearchIndex.mockMetricsFactory(), IndexDefinition.Type.SEARCH),
              flags);
      var source = BsonDocument.parse("{_id:1,'items.v':1,items:[{v:2,other:0}]}");
      var block = policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(source.get("_id")));
      BsonDocumentProcessor.process(BsonUtils.documentToRaw(source), block);
      writer.addDocuments(block.buildBlock());
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var declarations = BsonDocument.parse("{'items.v':3,'root.computed':0}");
        var rootRange = "{range:{path:'items.v',%s}}";
        var childRange = "{embeddedDocument:{path:'items',operator:" + rootRange + "}}";
        var splitZero = "gt:-0.0,lte:0.0";
        var nanToThree = "gte:NaN,lte:3.0";
        for (var entry :
            Map.of(
                    rootRange.formatted("gte:0,lte:2"), 1,
                    rootRange.formatted(splitZero), 0,
                    childRange.formatted("gte:3,lte:3"), 1,
                    childRange.formatted(nanToThree), 1)
                .entrySet()) {
          var body = BsonDocument.parse(entry.getKey()).append("computedFields", declarations);
          var query = translateComputed(body, index, reader, factory, false, false);
          assertThat(searcher.count(query)).isEqualTo(entry.getValue());
        }
        // A computed int64 remains between adjacent doubles even when the lower endpoint
        // rounds to the same double as that int64.
        var large = BsonDocument.parse("{'items.v':9007199254740993}");
        var exact =
            BsonDocument.parse(childRange.formatted("gt:9007199254740992.0,lte:9007199254740993"))
                .append("computedFields", large);
        assertThat(searcher.count(translateComputed(exact, index, reader, factory, false, false)))
            .isEqualTo(1);

        // Sort options carry the selector as BSON; recompiling it must retain its scope.
        var sortedBody =
            BsonDocument.parse(
                    "{exists:{path:'items.v'},sort:{'items.v':{order:1,embeddedDocument:{path:'items',operator:"
                        + rootRange.formatted(nanToThree)
                        + "}}}}")
                .append("computedFields", declarations);
        var parsed =
            (OperatorQuery)
                SearchQuery.fromBson(
                    sortedBody,
                    DEFAULT_OPTIONS,
                    new SearchQueryParseOptions(false, false, true, true));
        var binding =
            new ComputedBinding(parsed.computedFields().orElseThrow(), index, false, false);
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
                    Optional.of(binding))
                .orElseThrow();
        var parents = translateComputed(sortedBody, index, reader, factory, false, false);
        var sorted = searcher.search(parents, 1, sort);
        assertThat(sorted.scoreDocs).hasLength(1);
        assertThat(((BsonValue) ((FieldDoc) sorted.scoreDocs[0]).fields[0]).asNumber().intValue())
            .isEqualTo(3);

        var physicalFirst = rootRange.replace("'items.v'", "['items.v','root.computed']");
        var computedFirst = rootRange.replace("'items.v'", "['root.computed','items.v']");
        var reversedZero = "gt:0.0,lte:-0.0";
        for (var entry :
            Map.of(
                    childRange.formatted(splitZero), "inclusive",
                    rootRange.formatted(nanToThree), "greater than",
                    physicalFirst.formatted(splitZero), "inclusive",
                    computedFirst.formatted(nanToThree), "greater than",
                    rootRange.formatted(reversedZero), "greater than",
                    childRange.formatted(reversedZero), "inclusive",
                    physicalFirst.formatted(reversedZero), "greater than",
                    computedFirst.formatted(reversedZero), "greater than")
                .entrySet()) {
          var body = BsonDocument.parse(entry.getKey()).append("computedFields", declarations);
          var error =
              Assert.assertThrows(
                  InvalidQueryException.class,
                  () -> translateComputed(body, index, reader, factory, false, false));
          assertThat(error).hasMessageThat().contains(entry.getValue());
        }
      }
    }
  }

  @Test
  public void count_prohibitedExpression_onlyConfirmsAdmittedDocuments() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("storedSource", BsonBoolean.TRUE);
    definition.put("mappings", BsonDocument.parse("{fields:{open:{type:'boolean'}}}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var flags = FeatureFlags.withQueryFeaturesEnabled();
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            flags);
    try (var analyzer = new KeywordAnalyzer();
        var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig(analyzer))) {
      var policy =
          DefaultIndexingPolicy.create(
              analyzer,
              index.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
              new IndexMetricsUpdater.IndexingMetricsUpdater(
                  SearchIndex.mockMetricsFactory(), IndexDefinition.Type.SEARCH),
              flags);
      for (String json : List.of("{_id:1,open:false,qty:0}", "{_id:2,open:true,qty:5}")) {
        var source = BsonDocument.parse(json);
        var block =
            policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(source.get("_id")));
        BsonDocumentProcessor.process(BsonUtils.documentToRaw(source), block);
        writer.addDocuments(block.buildBlock());
      }
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        String json =
            "{computedFields:{ratio:{$divide:[1,'$qty']}},compound:{filter:[{equals:{path:'open',value:true}}],mustNot:[{range:{path:'ratio',gt:1}}]}}";
        var query =
            translateComputed(BsonDocument.parse(json), index, reader, factory, false, false);
        assertThat(searcher.count(query)).isEqualTo(1);
        assertThat(searcher.search(query, 2).scoreDocs[0].doc).isEqualTo(1);
        var reached =
            translateComputed(
                BsonDocument.parse(json.replace("value:true", "value:false")),
                index,
                reader,
                factory,
                false,
                false);
        Assert.assertThrows(
            ComputedFields.EvaluationException.class, () -> searcher.count(reached));
        // The id dictionary selects just the second document. Applying it as an
        // approximation would hide the first document's already-reached division error.
        var composed =
            BsonDocument.parse(
                "{computedFields:{fault:{$divide:[1,'$qty']},"
                    + "idKey:{$add:['$_id',0,0,0,0,0,0]}},compound:{filter:[{range:{path:'fault',gt:0}},"
                    + "{range:{path:'idKey',gt:1}}]}}");
        for (boolean prune : List.of(false, true)) {
          var intersected = translateComputed(composed, index, reader, factory, prune, false);
          assertThat(
                  Assert.assertThrows(
                      ComputedFields.EvaluationException.class, () -> searcher.count(intersected)))
              .hasMessageThat()
              .contains("fault");
        }
      }
    }
  }

  @Test
  public void createQuery_requiredThreshold_preservesSiblingErrorsAndIntersectsIsolatedCandidates()
      throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("storedSource", BsonBoolean.TRUE);
    var index = SearchIndexDefinition.fromBson(definition);
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.getDefault());
    var doc = new Document();
    doc.add(
        new StringField(
            FieldName.MetaField.FIELD_NAMES.getLuceneFieldName(), "rare", Field.Store.NO));
    var stored = BsonUtils.documentToRaw(BsonDocument.parse("{denom:1}"));
    doc.add(
        new StoredField(
            FieldName.StaticField.STORED_SOURCE.getLuceneFieldName(), stored.getBackingArray()));
    var fields = "{one:{$add:[1,0,0,0,0,0,0,0]},fault:{$divide:[1,{$ifNull:['$denom',0]}]}}";
    var threshold =
        "{compound:{minimumShouldMatch:2,should:[{exists:{path:'rare'}},"
            + "{equals:{path:'one',value:1}}]}}";
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      int rareDoc = 1023;
      for (int i = 0; i < rareDoc; i++) {
        writer.addDocument(new Document());
      }
      writer.addDocument(doc);
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        // Only the rare document has a valid denominator. The cheaper sibling is reached first.
        var fault = "{exists:{path:'fault'}}";
        for (String pair : List.of(fault + "," + threshold, threshold + "," + fault)) {
          var body =
              BsonDocument.parse(
                  "{compound:{filter:[" + pair + "]},computedFields:" + fields + "}");
          var query = translateComputed(body, index, reader, factory, false, false);
          Assert.assertThrows(
              ComputedFields.EvaluationException.class, () -> searcher.count(query));
        }

        var body =
            BsonDocument.parse(threshold).append("computedFields", BsonDocument.parse(fields));
        var query = translateComputed(body, index, reader, factory, false, false);
        assertThat(searcher.search(query, 2).scoreDocs[0].doc).isEqualTo(rareDoc);
        var weight =
            searcher.createWeight(
                searcher.rewrite(query), org.apache.lucene.search.ScoreMode.COMPLETE, 1);
        var twoPhase = weight.scorer(reader.leaves().getFirst()).twoPhaseIterator();
        assertThat(twoPhase.approximation().nextDoc()).isEqualTo(rareDoc);
        assertThat(twoPhase.matches()).isTrue();
        assertThat(twoPhase.approximation().nextDoc()).isEqualTo(DocIdSetIterator.NO_MORE_DOCS);
      }
    }
  }

  @Test
  public void search_requiredThreshold_keepsTokenPostingForRootAndScopedSort() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("storedSource", BsonBoolean.TRUE);
    String fields = "tag:{type:'token'},rare:{type:'boolean'},qty:{type:'number'}";
    definition.put(
        "mappings",
        BsonDocument.parse(
            "{fields:{"
                + fields
                + ",lots:{type:'embeddedDocuments',storedSource:true,fields:{"
                + fields
                + "}}}}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var flags = FeatureFlags.withQueryFeaturesEnabled();
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            flags);
    try (var analyzer = new KeywordAnalyzer();
        var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig(analyzer))) {
      var policy =
          DefaultIndexingPolicy.create(
              analyzer,
              index.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
              new IndexMetricsUpdater.IndexingMetricsUpdater(
                  SearchIndex.mockMetricsFactory(), IndexDefinition.Type.SEARCH),
              flags);
      for (int i = 0; i < 128; i++) {
        var row = BsonDocument.parse(i % 2 == 0 ? "{tag:'held',qty:0}" : "{tag:'ready',qty:8}");
        if (i < 2) {
          row.put("rare", BsonBoolean.TRUE);
        }
        var source = row.clone();
        source.put("_id", new BsonInt32(i));
        source.put("lots", new BsonArray(List.of(row)));
        var block =
            policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(source.get("_id")));
        BsonDocumentProcessor.process(BsonUtils.documentToRaw(source), block);
        writer.addDocuments(block.buildBlock());
      }

      // The token has 64 postings per scope. With a lead cost of 2 Lucene picks doc values,
      // whose approximation includes the first rare document and its zero divisor.
      var threshold =
          """
          {compound:{minimumShouldMatch:3,should:[
            {exists:{path:'%1$srare'}},
            {range:{path:'%1$sa',gt:0}},
            {compound:{filter:[
              {equals:{path:'%1$stag',value:'ready'}},
              {range:{path:'%1$sb',gt:0}}
            ]}}
          ]}}
          """;
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        for (boolean prune : List.of(false, true)) {
          for (boolean memo : List.of(false, true)) {
            var query = computedQuery(threshold.formatted(""), index, reader, factory, prune, memo);
            assertThat(searcher.count(query)).isEqualTo(1);
            var hits = searcher.search(query, 2).scoreDocs;
            assertThat(hits).hasLength(1);
            assertThat(
                    LuceneDocumentIdEncoder.documentIdFromLuceneDocument(
                        searcher.storedFields().document(hits[0].doc)))
                .isEqualTo(new BsonInt32(1));
            assertScopedThresholdSort(
                "{exists:{path:'rare'}}",
                threshold.formatted("lots."),
                "lots.c",
                5,
                index,
                searcher,
                factory,
                prune,
                memo);
            assertScopedThresholdSort(
                "{exists:{path:'rare'}}",
                threshold.formatted("lots."),
                "lots.qty",
                8,
                index,
                searcher,
                factory,
                prune,
                memo);

            var invalid =
                computedQuery(
                    threshold.formatted("").replace("ready", "held"),
                    index,
                    reader,
                    factory,
                    prune,
                    memo);
            assertThat(
                    Assert.assertThrows(
                        ComputedFields.EvaluationException.class, () -> searcher.count(invalid)))
                .hasMessageThat()
                .contains("Cannot divide by zero");
          }
        }
      }
    }
  }

  @Test
  public void explain_satisfiedComputedFilter_skipsOptionalError() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("storedSource", BsonBoolean.TRUE);
    var index = SearchIndexDefinition.fromBson(definition);
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.getDefault());
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      var doc = new Document();
      doc.add(
          new StringField(
              FieldName.MetaField.FIELD_NAMES.getLuceneFieldName(), "listed", Field.Store.NO));
      writer.addDocument(doc);
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var stage =
            "{computedFields:{bad:{$divide:[1,0]}},compound:{must:[{exists:{path:'listed'}}],"
                + "filter:[{compound:{should:[{exists:{path:'listed'}},{exists:{path:'bad'}}]}}]}}";
        var query =
            translateComputed(BsonDocument.parse(stage), index, reader, factory, false, false);
        var hit = searcher.search(query, 1).scoreDocs[0];
        var filterOnly =
            translateComputed(
                BsonDocument.parse(stage.replace("must:[{exists:{path:'listed'}}],", "")),
                index,
                reader,
                factory,
                false,
                false);
        var filteredHit = searcher.search(filterOnly, 1).scoreDocs[0];
        assertThat(filteredHit.score).isEqualTo(0f);
        // Check for a fixed point before calling IndexSearcher.explain: an extra
        // constant-score wrapper on each rewrite would otherwise overflow the stack.
        @Var Query wrapped = ScoreDetailsWrappedQuery.wrap(filterOnly);
        for (int i = 0; i < 8; i++) {
          wrapped = wrapped.rewrite(searcher);
        }
        assertThat(wrapped.rewrite(searcher)).isSameInstanceAs(wrapped);
        for (boolean cached : List.of(true, false)) {
          searcher.setQueryCache(cached ? new LRUQueryCache(16, 1 << 20) : null);
          var detail = searcher.explain(ScoreDetailsWrappedQuery.wrap(filterOnly), filteredHit.doc);
          assertThat(detail.isMatch()).isTrue();
          assertThat(detail.getValue().floatValue()).isEqualTo(filteredHit.score);
          var scoredDetail = searcher.explain(ScoreDetailsWrappedQuery.wrap(query), hit.doc);
          assertThat(scoredDetail.getValue().floatValue()).isEqualTo(hit.score);
          if (!cached) {
            assertThat(scoredDetail.toString()).contains("confirmed should[0]");
            assertThat(scoredDetail.toString()).doesNotContain("confirmed should[1]");
          }
        }
        var required =
            translateComputed(
                BsonDocument.parse(
                    stage.replace(
                        "should:[{exists:{path:'listed'", "should:[{exists:{path:'absent'")),
                index,
                reader,
                factory,
                false,
                false);
        Assert.assertThrows(
            ComputedFields.EvaluationException.class, () -> searcher.count(required));
        var scored =
            translateComputed(
                BsonDocument.parse(stage.replace("filter:[", "should:[")),
                index,
                reader,
                factory,
                false,
                false);
        Assert.assertThrows(
            ComputedFields.EvaluationException.class, () -> searcher.search(scored, 1));
      }
    }
  }

  @Test
  public void count_falseComputedSibling_preservesReachedError() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("storedSource", BsonBoolean.TRUE);
    var index = SearchIndexDefinition.fromBson(definition);
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.getDefault());
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(new Document());
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        for (String first : List.of("0", "'$absent'")) {
          for (boolean prune : List.of(false, true)) {
            var body =
                BsonDocument.parse(
                    "{computedFields:{fault:{$divide:[1,0]},limit:{$add:["
                        + first
                        + ",0,0,0,0,0]}},compound:{filter:[{range:{path:'fault',gt:0}},"
                        + "{range:{path:'limit',gt:0}}]}}");
            var query = translateComputed(body, index, reader, factory, prune, false);
            var failure =
                Assert.assertThrows(
                    ComputedFields.EvaluationException.class, () -> searcher.count(query));
            assertThat(failure).hasMessageThat().contains("fault");
          }
        }
      }
    }
  }

  @Test
  public void createSort_legacyScopedPhysicalKey_preservesValidation() throws Exception {
    var factory = scopedSortTestFactory(Representation.INT64);
    var scope =
        new EmbeddedSortScope(
            FieldPath.parse("variants"), BsonDocument.parse("{exists:{path:'variants.inStock'}}"));
    var sort = scopedSortSpec(scope);
    var beta = new SortBetaV1(sort.getSortFields());
    var omit = QueryOptimizationFlagsBuilder.builder().omitSearchDocumentResults(true).build();
    try (var reader = new MultiReader()) {
      assertThat(
              factory.createSort(
                  Optional.of(sort),
                  Optional.empty(),
                  scopedMapping(),
                  Optional.empty(),
                  DEFAULT_OPTIONS,
                  Optional.empty(),
                  false,
                  reader,
                  true))
          .isPresent();
      assertThat(
              factory.createSort(
                  Optional.of(beta),
                  Optional.empty(),
                  scopedMapping(),
                  Optional.empty(),
                  omit,
                  Optional.empty(),
                  false,
                  reader,
                  true))
          .isEmpty();
      Assert.assertThrows(
          InvalidQueryException.class,
          () ->
              factory.createSort(
                  Optional.of(beta),
                  Optional.empty(),
                  scopedMapping(),
                  Optional.empty(),
                  DEFAULT_OPTIONS,
                  Optional.empty(),
                  false,
                  reader,
                  true));
      Assert.assertThrows(
          InvalidQueryException.class,
          () ->
              factory.createSort(
                  Optional.of(beta),
                  Optional.empty(),
                  scopedMapping(),
                  Optional.empty(),
                  omit,
                  Optional.empty(),
                  true,
                  reader,
                  true));
    }
  }

  private static void assertJoinedSource(
      boolean nested,
      SearchIndexDefinition index,
      IndexSearcher searcher,
      LuceneSearchQueryFactoryDistributor factory,
      BsonDocument body,
      String sourceField,
      int expectedValue)
      throws Exception {
    body.put("returnStoredSource", BsonBoolean.TRUE);
    var parsed =
        (OperatorQuery)
            SearchQuery.fromBson(
                body, DEFAULT_OPTIONS, new SearchQueryParseOptions(false, false, true, true));
    var binding =
        parsed.computedFields().isPresent()
            ? Optional.of(
                new ComputedBinding(parsed.computedFields().orElseThrow(), index, false, false))
            : Optional.<ComputedBinding>empty();
    Callable<Query> translate =
        () ->
            factory.createQuery(
                parsed.operator(),
                searcher.getIndexReader(),
                parsed.returnScope(),
                DEFAULT_OPTIONS,
                Optional.empty(),
                binding);
    if (!nested) {
      var failure = Assert.assertThrows(InvalidQueryException.class, translate::call);
      assertThat(failure).hasMessageThat().contains("structural descendant");
      return;
    }
    var hits = searcher.search(translate.call(), 10).scoreDocs;
    assertThat(hits).hasLength(1);
    var bytes =
        searcher
            .storedFields()
            .document(hits[0].doc)
            .getBinaryValue(FieldName.StaticField.STORED_SOURCE.getLuceneFieldName());
    var source = new RawBsonDocument(bytes.bytes, bytes.offset, bytes.length);
    assertThat(source.getInt32(sourceField).getValue()).isEqualTo(expectedValue);
  }

  @Test
  public void bind_dottedContainerAlias_reservesNameInBothScopes() throws Exception {
    for (boolean child : List.of(false, true)) {
      var aliases =
          BsonDocument.parse(
              "{catalog:{type:'document',fields:{entry:{type:'document',dynamic:true}}},'catalog.entry':{type:'number'}}");
      var mappings =
          new BsonDocument(
              "fields",
              child
                  ? new BsonDocument(
                      "lots",
                      BsonDocument.parse("{type:'embeddedDocuments'}").append("fields", aliases))
                  : aliases);
      var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
      definition.put("mappings", mappings);
      var index = SearchIndexDefinition.fromBson(definition);
      String key = child ? "lots.catalog.entry" : "catalog.entry";
      Assert.assertThrows(
          InvalidQueryException.class,
          () ->
              new ComputedBinding(
                  ComputedFields.parse(new BsonDocument(key, new org.bson.BsonInt32(1))),
                  index,
                  false,
                  false));
      var fields =
          new ComputedBinding(
              ComputedFields.parse(new BsonDocument(key + ".rank", new org.bson.BsonInt32(1))),
              index,
              false,
              false);
      assertThat(
              fields.contains(
                  FieldPath.parse(key + ".rank"),
                  child ? Optional.of(FieldPath.parse("lots")) : Optional.empty()))
          .isTrue();
    }
  }

  @Test
  public void moreLikeThisUsesPublicDottedNamesForShadowing() throws Exception {
    var index = SearchIndexDefinitionBuilder.VALID_INDEX;
    var fields =
        new ComputedBinding(
            ComputedFields.parse(BsonDocument.parse("{labels:3}")), index, false, false);
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.getDefault());
    var term = MoreLikeThisTestUtil.termQuery("labels.note", "pickup").getTerm();
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int i = 0; i < 2; i++) {
        writer.addDocument(List.of(new StringField(term.field(), term.text(), Field.Store.NO)));
      }
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var context = SingleQueryContext.createQueryRoot(reader);
        for (String example : List.of("{labels:{note:'pickup'}}", "{'labels.note':'pickup'}")) {
          var like = OperatorBuilder.moreLikeThis().like(BsonDocument.parse(example)).build();
          assertThat(searcher.count(factory.createQuery(like, context))).isEqualTo(2);
          assertThat(
                  searcher.count(
                      factory.createQuery(like, context.withComputed(Optional.of(fields)))))
              .isEqualTo(0);
        }
      }
    }
  }

  @Test
  public void betaSortRejectsVirtualKeysBeforeOmittingOrCollectingHits() throws Exception {
    var index =
        SearchIndexDefinitionBuilder.from(SearchIndexDefinitionBuilder.VALID_INDEX)
            .mappings(
                DocumentFieldDefinitionBuilder.builder()
                    .dynamic(false)
                    .field(
                        "physicalKey",
                        FieldDefinitionBuilder.builder()
                            .sortableNumberBetaV1(new SortableNumberBetaV1FieldDefinition())
                            .build())
                    .build())
            .build();
    var fields =
        new ComputedBinding(
            ComputedFields.parse(BsonDocument.parse("{rankKey:3}")), index, false, false);
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.getDefault());
    var beta =
        SortSpecBuilder.builder()
            .sortField(
                SortFieldBuilder.builder()
                    .path("rankKey")
                    .sortOption(UserFieldSortOptions.DEFAULT_ASC)
                    .build())
            .buildSortBetaV1();
    var physical =
        SortSpecBuilder.builder()
            .sortField(
                SortFieldBuilder.builder()
                    .path("physicalKey")
                    .sortOption(UserFieldSortOptions.DEFAULT_ASC)
                    .build())
            .buildSortBetaV1();
    try (var reader = new MultiReader()) {
      var mapping =
          new FieldToSortableTypesMapping(
              ImmutableSetMultimap.of(
                  FieldPath.parse("physicalKey"), FieldName.TypeField.SORTABLE_NUMBER_BETA_V1),
              ImmutableMap.of());
      var original =
          factory.createSort(
              Optional.of(physical),
              Optional.empty(),
              mapping,
              Optional.empty(),
              DEFAULT_OPTIONS,
              Optional.empty(),
              false,
              reader,
              false);
      assertThat(
              factory.createSort(
                  Optional.of(physical),
                  Optional.empty(),
                  mapping,
                  Optional.empty(),
                  DEFAULT_OPTIONS,
                  Optional.empty(),
                  false,
                  reader,
                  false,
                  Optional.of(fields)))
          .isEqualTo(original);
      for (boolean omit : List.of(false, true)) {
        var failure =
            Assert.assertThrows(
                InvalidQueryException.class,
                () ->
                    factory.createSort(
                        Optional.of(beta),
                        Optional.empty(),
                        FieldToSortableTypesMapping.create(reader),
                        Optional.empty(),
                        QueryOptimizationFlagsBuilder.builder()
                            .omitSearchDocumentResults(omit)
                            .build(),
                        Optional.empty(),
                        false,
                        reader,
                        false,
                        Optional.of(fields)));
        assertThat(failure).hasMessageThat().contains("sortBetaV1");
      }
    }
  }

  @Test
  public void computedInBuildsMembershipOnceAcrossPathsAndHonorsClauseLimit() throws Exception {
    var index = SearchIndexDefinitionBuilder.VALID_INDEX;
    var fields =
        new ComputedBinding(
            ComputedFields.parse(BsonDocument.parse("{a:1,b:2,c:3}")), index, false, false);
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.getDefault());
    var in =
        OperatorBuilder.in().paths(List.of("a", "b", "c")).longs(List.of(19L, 7L, 31L)).build();
    var reads = new AtomicInteger();
    var values =
        new AbstractList<NonNullValue>() {
          @Override
          public NonNullValue get(int i) {
            // The first value also identifies the type of each path.
            if (i > 0) reads.incrementAndGet();
            return in.values().get(i);
          }

          @Override
          public int size() {
            return in.values().size();
          }
        };
    try (var reader = DirectoryReader.open(directory)) {
      var context = SingleQueryContext.createQueryRoot(reader).withComputed(Optional.of(fields));
      factory.createQuery(
          new InOperator(in.score(), in.paths(), values, Optional.empty()), context);
      assertThat(reads.get()).isEqualTo(values.size() - 1);
      var tooMany =
          Collections.nCopies(IndexSearcher.getMaxClauseCount() + 1, FieldPath.parse("a"));
      var error =
          Assert.assertThrows(
              InvalidQueryException.class,
              () ->
                  factory.createQuery(
                      new InOperator(in.score(), tooMany, values, Optional.empty()), context));
      assertThat(error).hasMessageThat().contains("too many sub-queries");
    }
  }

  @Test
  public void testCompoundDefinition() throws Exception {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .should(OperatorBuilder.term().path("title").query("godfather").build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    builder.add(shouldClause(new TermQuery(new Term("$type:string/title", "godfather"))));
    Query expected = builder.build();
    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundDefinitionShouldMinimumMatch() throws InvalidQueryException, IOException {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .should(OperatorBuilder.term().path("title").query("godfather").build())
            .should(OperatorBuilder.term().path("title").query("nemo").build())
            .minimumShouldMatch(1)
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    builder.setMinimumNumberShouldMatch(1);
    builder.add(shouldClause(new TermQuery(new Term("$type:string/title", "godfather"))));
    builder.add(shouldClause(new TermQuery(new Term("$type:string/title", "nemo"))));
    Query expected = builder.build();
    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundDefinitionMustNot() throws Exception {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .mustNot(OperatorBuilder.term().path("title").query("godfather").build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    builder.add(new DisableBulkScorerQuery(new MatchAllDocsQuery()), BooleanClause.Occur.FILTER);
    builder.add(
        BooleanComposer.mustNotClause(new TermQuery(new Term("$type:string/title", "godfather"))));
    Query expected = builder.build();
    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundMustNotNonEmbeddedQueryToRootDocs() throws Exception {
    CompoundOperator operator =
        OperatorBuilder.compound()
            .mustNot(OperatorBuilder.term().path("title").query("godfather").build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();

    builder.add(
        new DisableBulkScorerQuery(new TermQuery(new Term("$meta/embeddedRoot", "T"))),
        BooleanClause.Occur.FILTER);
    builder.add(
        BooleanComposer.mustNotClause(new TermQuery(new Term("$type:string/title", "godfather"))));
    Query expected = builder.build();

    LuceneSearchTranslation.mapped(
            DocumentFieldDefinitionBuilder.builder()
                .field(
                    "foo",
                    FieldDefinitionBuilder.builder()
                        .embeddedDocuments(
                            EmbeddedDocumentsFieldDefinitionBuilder.builder().dynamic(true).build())
                        .build())
                .build())
        .assertTranslatedTo(operator, expected);
  }

  @Test
  public void testCompoundMustNotEmbeddedQueryToRootDocs() throws Exception {
    CompoundOperator operator =
        OperatorBuilder.compound()
            .mustNot(
                OperatorBuilder.embeddedDocument()
                    .path("foo")
                    .operator(OperatorBuilder.term().path("foo.title").query("godfather").build())
                    .build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();

    builder.add(
        new DisableBulkScorerQuery(new TermQuery(new Term("$meta/embeddedRoot", "T"))),
        BooleanClause.Occur.FILTER);
    builder.add(
        BooleanComposer.mustNotClause(
            new WrappedToParentBlockJoinQuery(
                new DisableBulkScorerQuery(
                    new TermQuery(new Term("$embedded:3/foo/$type:string/foo.title", "godfather"))),
                new QueryBitSetProducer(new TermQuery(new Term("$meta/embeddedRoot", "T"))),
                ScoreMode.Total)));

    Query expected = builder.build();

    LuceneSearchTranslation.mapped(
            DocumentFieldDefinitionBuilder.builder()
                .field(
                    "foo",
                    FieldDefinitionBuilder.builder()
                        .embeddedDocuments(
                            EmbeddedDocumentsFieldDefinitionBuilder.builder().dynamic(true).build())
                        .build())
                .build())
        .assertTranslatedTo(operator, expected);
  }

  @Test
  public void testCompoundDefinitionMustNotWithMust() throws Exception {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .must(OperatorBuilder.term().path("title").query("nemo").build())
            .mustNot(OperatorBuilder.term().path("title").query("godfather").build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    builder.add(
        BooleanComposer.mustClause(
            new DisableBulkScorerQuery(new TermQuery(new Term("$type:string/title", "nemo")))));
    builder.add(
        BooleanComposer.mustNotClause(new TermQuery(new Term("$type:string/title", "godfather"))));
    Query expected = builder.build();
    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundFilterWithMustNotWrapsRequiredClause() throws Exception {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .filter(OperatorBuilder.term().path("genre").query("action").build())
            .mustNot(OperatorBuilder.term().path("genre").query("horror").build())
            .build();

    // +required -mustNot with a single required clause => ReqExclBulkScorer over the required
    // clause's own bulk scorer. The required (FILTER) clause is wrapped in DisableBulkScorerQuery
    // so
    // Lucene uses Weight.DefaultBulkScorer instead of the (regressed) DenseConjunctionBulkScorer.
    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    builder.add(
        new DisableBulkScorerQuery(new TermQuery(new Term("$type:string/genre", "action"))),
        BooleanClause.Occur.FILTER);
    builder.add(
        BooleanComposer.mustNotClause(new TermQuery(new Term("$type:string/genre", "horror"))));
    Query expected = builder.build();
    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundFilterWithMustNotSelectsDefaultBulkScorer() throws Exception {
    // Runtime companion to testCompoundFilterWithMustNotWrapsRequiredClause: that test only checks
    // the query shape, so it would still pass if a future Lucene change stopped the wrapper from
    // flipping BulkScorer selection. Here we build a real index and assert on the actual BulkScorer
    // Lucene picks.
    String field = "$type:string/genre";
    Term action = new Term(field, "action");
    Term horror = new Term(field, "horror");

    TemporaryFolder temporaryFolder = TestUtils.getTempFolder();
    try (Directory directory = new MMapDirectory(temporaryFolder.getRoot().toPath())) {
      // A dense required clause (docFreq >= maxDoc / DENSITY_THRESHOLD_INVERSE over a segment of at
      // least WINDOW_SIZE/2 docs) is what makes Lucene select DenseConjunctionBulkScorer for the
      // unwrapped clause. forceMerge(1) keeps it a single segment.
      try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
        for (int i = 0; i < 3000; i++) {
          Document doc = new Document();
          doc.add(new StringField(field, "action", Field.Store.NO));
          if (i % 4 == 0) {
            doc.add(new StringField(field, "horror", Field.Store.NO));
          }
          writer.addDocument(doc);
        }
        writer.forceMerge(1);
      }

      try (IndexReader reader = DirectoryReader.open(directory)) {
        IndexSearcher searcher = new IndexSearcher(reader);

        // Sanity: without the wrapper the dense required clause selects the (regressed)
        // DenseConjunctionBulkScorer, so the mitigation has something to disable.
        assertThat(leafBulkScorer(searcher, new TermQuery(action)).getClass().getSimpleName())
            .isEqualTo("DenseConjunctionBulkScorer");

        // With the wrapper the required clause's own BulkScorer -- the one BooleanScorerSupplier
        // forwards verbatim into ReqExclBulkScorer -- is Weight.DefaultBulkScorer.
        assertThat(
                leafBulkScorer(searcher, new DisableBulkScorerQuery(new TermQuery(action)))
                    .getClass()
                    .getSimpleName())
            .isEqualTo("DefaultBulkScorer");

        // End to end: the wrapped +filter -mustNot compound runs as a ReqExclBulkScorer.
        BooleanQuery compound =
            new BooleanQuery.Builder()
                .add(new DisableBulkScorerQuery(new TermQuery(action)), BooleanClause.Occur.FILTER)
                .add(BooleanComposer.mustNotClause(new TermQuery(horror)))
                .build();
        assertThat(leafBulkScorer(searcher, compound).getClass().getSimpleName())
            .isEqualTo("ReqExclBulkScorer");
      }
    }
  }

  private static BulkScorer leafBulkScorer(IndexSearcher searcher, Query query) throws IOException {
    Query rewritten = searcher.rewrite(query);
    Weight weight =
        searcher.createWeight(rewritten, org.apache.lucene.search.ScoreMode.COMPLETE_NO_SCORES, 1f);
    LeafReaderContext leaf = searcher.getIndexReader().leaves().get(0);
    return weight.bulkScorer(leaf);
  }

  @Test
  public void testCompoundFilterWithMustNotNotWrappedWhenFlagDisabled() throws Exception {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .filter(OperatorBuilder.term().path("genre").query("action").build())
            .mustNot(OperatorBuilder.term().path("genre").query("horror").build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    builder.add(
        new TermQuery(new Term("$type:string/genre", "action")), BooleanClause.Occur.FILTER);
    builder.add(
        BooleanComposer.mustNotClause(new TermQuery(new Term("$type:string/genre", "horror"))));
    Query expected = builder.build();
    LuceneSearchTranslation.getWithDynamicFeatureFlagDisabled(
            DynamicFeatureFlags.DISABLE_BULK_SCORER_QUERY_FOR_COMPOUND_REQ_EXCL)
        .assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundTwoRequiredClausesWithMustNotNotWrapped() throws Exception {
    // Two required clauses (FILTER + MUST): Lucene builds its own conjunction from the clause
    // scorers (not their bulk scorers), so wrapping a leaf would have no effect; the bitset
    // AND-intersection is also a genuine optimization. Leave the clauses unwrapped.
    CompoundOperator definition =
        OperatorBuilder.compound()
            .filter(OperatorBuilder.term().path("genre").query("action").build())
            .must(OperatorBuilder.term().path("title").query("nemo").build())
            .mustNot(OperatorBuilder.term().path("genre").query("horror").build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    builder.add(filterClause(new TermQuery(new Term("$type:string/genre", "action"))));
    builder.add(BooleanComposer.mustClause(new TermQuery(new Term("$type:string/title", "nemo"))));
    builder.add(
        BooleanComposer.mustNotClause(new TermQuery(new Term("$type:string/genre", "horror"))));
    Query expected = builder.build();
    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundDefinitionMultiple() throws Exception {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .should(OperatorBuilder.term().path("title").query("star wars").build())
            .must(OperatorBuilder.term().path("title").query("godfather").build())
            .mustNot(OperatorBuilder.term().path("director").query("james cameroon").build())
            .filter(OperatorBuilder.term().path("director").query("steven spielberg").build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    builder.add(filterClause(new TermQuery(new Term("$type:string/director", "steven spielberg"))));
    builder.add(
        BooleanComposer.mustClause(new TermQuery(new Term("$type:string/title", "godfather"))));
    builder.add(
        BooleanComposer.mustNotClause(
            new TermQuery(new Term("$type:string/director", "james cameroon"))));
    builder.add(shouldClause(new TermQuery(new Term("$type:string/title", "star wars"))));

    Query expected = builder.build();
    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundDefinitionScoreConstant() throws InvalidQueryException, IOException {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .must(OperatorBuilder.term().path("title").query("godfather").build())
            .score(ScoreBuilder.constant().value(2).build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    Query expected =
        new BoostQuery(
            new ConstantScoreQuery(
                builder
                    .add(
                        BooleanComposer.mustClause(
                            new TermQuery(new Term("$type:string/title", "godfather"))))
                    .build()),
            2);

    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundDefinitionScoreBoost() throws InvalidQueryException, IOException {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .must(OperatorBuilder.term().path("title").query("godfather").build())
            .score(ScoreBuilder.valueBoost().value(2).build())
            .build();

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    Query expected =
        new BoostQuery(
            builder
                .add(
                    BooleanComposer.mustClause(
                        new TermQuery(new Term("$type:string/title", "godfather"))))
                .build(),
            2);

    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundDefinitionScoreDismax() throws InvalidQueryException, IOException {
    Operator definition =
        OperatorBuilder.compound()
            .should(OperatorBuilder.term().path("title").query("godfather").build())
            .should(OperatorBuilder.term().path("title").query("nemo").build())
            .score(ScoreBuilder.dismax().tieBreakerScore(0.2f).build())
            .build();

    List<Query> shouldQueries =
        Arrays.asList(
            new TermQuery(new Term("$type:string/title", "godfather")),
            new TermQuery(new Term("$type:string/title", "nemo")));

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    builder.add(shouldClause(new DisjunctionMaxQuery(shouldQueries, 0.2f)));
    Query expected = builder.build();

    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testCompoundDefinitionDismaxSubclauseScores()
      throws InvalidQueryException, IOException {
    CompoundOperator definition =
        OperatorBuilder.compound()
            .should(
                OperatorBuilder.term()
                    .path("title")
                    .query("john")
                    .score(ScoreBuilder.valueBoost().value(2).build())
                    .build())
            .should(
                OperatorBuilder.term()
                    .path("title")
                    .query("wick")
                    .score(ScoreBuilder.valueBoost().value(4).build())
                    .build())
            .score(ScoreBuilder.dismax().tieBreakerScore(0.2f).build())
            .build();

    List<Query> shouldQueries =
        Arrays.asList(
            new BoostQuery(new TermQuery(new Term("$type:string/title", "john")), 2),
            new BoostQuery(new TermQuery(new Term("$type:string/title", "wick")), 4));

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    Query expected =
        builder.add(shouldClause(new DisjunctionMaxQuery(shouldQueries, 0.2f))).build();

    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testTermDefinition() throws Exception {
    TermOperator definition = OperatorBuilder.term().path("title").query("godfather").build();

    Query expected = new TermQuery(new Term("$type:string/title", "godfather"));
    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testTermQueryIsNormalized() throws Exception {
    var definition = OperatorBuilder.term().path("title").query("God FaThers").build();

    Query expected = new TermQuery(new Term("$type:string/title", "god fathers"));
    LuceneSearchTranslation.analyzer("lucene.english").assertTranslatedTo(definition, expected);
  }

  @Test
  public void testTermWildcardQueryIsNormalized() throws Exception {
    var definition =
        OperatorBuilder.term().wildcard(true).path("title").query("God FaThers").build();

    Query expected = new WildcardQuery(new Term("$type:string/title", "god fathers"));
    LuceneSearchTranslation.analyzer("lucene.english").assertTranslatedTo(definition, expected);
  }

  @Test
  public void testTermRegexQueryIsNormalized() throws Exception {
    var definition = OperatorBuilder.term().regex(true).path("title").query("God FaThers").build();

    Query expected = new RegexpQuery(new Term("$type:string/title", "god fathers"));
    LuceneSearchTranslation.analyzer("lucene.english").assertTranslatedTo(definition, expected);
  }

  @Test
  public void testTermPrefixQueryIsNormalized() throws Exception {
    var definition = OperatorBuilder.term().prefix(true).path("title").query("God FaThers").build();

    Query expected = new PrefixQuery(new Term("$type:string/title", "god fathers"));
    LuceneSearchTranslation.analyzer("lucene.english").assertTranslatedTo(definition, expected);
  }

  @Test
  public void testTermFuzzyQueryIsNormalized() throws Exception {
    var definition =
        OperatorBuilder.term()
            .fuzzy(
                TermOperatorBuilder.fuzzyBuilder()
                    .maxEdits(1)
                    .maxExpansions(1)
                    .prefixLength(1)
                    .build())
            .path("title")
            .query("God FaThers")
            .build();

    Query expected = new FuzzyQuery(new Term("$type:string/title", "god fathers"), 1, 1, 1, true);
    LuceneSearchTranslation.analyzer("lucene.english").assertTranslatedTo(definition, expected);
  }

  @Test
  public void facetOpeningUsesTheFirstSynonymMappingAcrossCompilations() throws Exception {
    var definitions =
        SynonymMappingDefinitionBuilder.builder()
            .name("en")
            .analyzer("fieldAnalyzer")
            .synonymSourceDefinition("words")
            .buildAsList();
    var index = getIndexDefinition(definitions);
    var analyzers = getAnalyzerRegistry();
    var synonyms = LuceneSynonymRegistry.create(analyzers, index.getSynonymMap(), Optional.empty());
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            analyzers,
            synonyms,
            queryMetrics(),
            false,
            FeatureFlags.withQueryFeaturesEnabled());
    var operator =
        OperatorBuilder.text()
            .path("fieldWithAnalyzer")
            .query("fast")
            .synonyms("en")
            .matchCriteria(TextOperator.MatchCriteria.ANY)
            .build();
    var phrase =
        OperatorBuilder.phrase().path("fieldWithAnalyzer").query("fast").synonyms("en").build();
    var opening = DEFAULT_OPTIONS.forFacetOpening();
    try (var reader = new MultiReader()) {
      var first = new java.util.IdentityHashMap<Operator, Query>();
      for (String word : List.of("quick", "swift")) {
        var builder = synonyms.mappingBuilder(index.getSynonymMap().get("en"));
        builder.addDocument(SynonymDocumentBuilder.equivalent(List.of("fast", word)));
        synonyms.update("en", builder.build());
        for (Operator test : List.of(operator, phrase)) {
          var compiled = factory.createQuery(test, reader, Optional.empty(), opening);
          if (word.equals("quick")) {
            first.put(test, compiled);
          } else {
            assertThat(compiled).isEqualTo(first.get(test));
            assertThat(
                    factory.createQuery(
                        test, reader, Optional.empty(), DEFAULT_OPTIONS.forFacetOpening()))
                .isNotEqualTo(compiled);
          }
        }
      }
    }
  }

  @Test
  public void testTextSynonymQuery() throws Exception {
    var operator =
        OperatorBuilder.text()
            .path("fieldWithAnalyzer")
            .query("fast")
            .synonyms("en")
            .matchCriteria(TextOperator.MatchCriteria.ANY)
            .build();

    List<SynonymMappingDefinition> synonyms =
        SynonymMappingDefinitionBuilder.builder()
            .name("en")
            .analyzer("fieldAnalyzer")
            .synonymSourceDefinition("my_synonyms")
            .buildAsList();

    SearchIndexDefinition indexDefinition = getIndexDefinition(synonyms);
    AnalyzerRegistry registry = getAnalyzerRegistry();
    SynonymRegistry synonymRegistry =
        LuceneSynonymRegistry.create(registry, indexDefinition.getSynonymMap(), Optional.empty());

    List<String> equivalentSynonyms = List.of("fast", "quick");

    SynonymMapping.Builder builder =
        synonymRegistry.mappingBuilder(indexDefinition.getSynonymMap().get("en"));
    builder.addDocument(SynonymDocumentBuilder.equivalent(equivalentSynonyms));
    synonymRegistry.update("en", builder.build());

    Query expected =
        BooleanComposer.should(
            new SynonymQuery.Builder("$type:string/fieldWithAnalyzer")
                .addTerm(new Term("$type:string/fieldWithAnalyzer", "fast"))
                // this duplication is done by Lucene QueryBuilder and is expected. See
                // SynonymQueryUtil for more information on how this query is built.
                .addTerm(new Term("$type:string/fieldWithAnalyzer", "fast"))
                .addTerm(new Term("$type:string/fieldWithAnalyzer", "quick"))
                .build(),
            new BoostQuery(new TermQuery(new Term("$type:string/fieldWithAnalyzer", "fast")), 2));

    LuceneSearchTranslation.synonyms(registry, indexDefinition, synonymRegistry)
        .assertTranslatedTo(operator, expected);
  }

  @Test
  public void testPhraseSlop0TextSynonymQuery() throws Exception {
    var operator =
        OperatorBuilder.text().path("fieldWithAnalyzer").query("fast").synonyms("en").build();

    List<SynonymMappingDefinition> synonyms =
        SynonymMappingDefinitionBuilder.builder()
            .name("en")
            .analyzer("fieldAnalyzer")
            .synonymSourceDefinition("my_synonyms")
            .buildAsList();

    SearchIndexDefinition indexDefinition = getIndexDefinition(synonyms);
    AnalyzerRegistry registry = getAnalyzerRegistry();
    SynonymRegistry synonymRegistry =
        LuceneSynonymRegistry.create(registry, indexDefinition.getSynonymMap(), Optional.empty());

    List<String> equivalentSynonyms = List.of("fast", "quick");

    SynonymMapping.Builder builder =
        synonymRegistry.mappingBuilder(indexDefinition.getSynonymMap().get("en"));
    builder.addDocument(SynonymDocumentBuilder.equivalent(equivalentSynonyms));
    synonymRegistry.update("en", builder.build());

    SearchQueryFactoryContext queryFactoryContext =
        new SearchQueryFactoryContext(
            registry,
            LuceneAnalyzer.queryAnalyzer(indexDefinition, registry),
            indexDefinition.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
            synonymRegistry,
            new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory()),
            FeatureFlags.getDefault());

    StringPathQuery spq =
        new StringPathQuery("fast", StringPathBuilder.fieldPath("fieldWithAnalyzer"));
    Analyzer analyzer =
        queryFactoryContext.getSynonymAnalyzer("en", spq.getPath(), Optional.empty());
    TokenStream queryGraph = analyzer.tokenStream("$type:string/fieldWithAnalyzer", spq.getQuery());
    TokenStreamToTermAutomatonQuery termAutomatonQuery = new TokenStreamToTermAutomatonQuery();
    Query expected =
        SafeTermAutomatonQueryWrapper.create(
            termAutomatonQuery.toQuery("$type:string/fieldWithAnalyzer", queryGraph));
    queryGraph.close();

    var actual =
        LuceneSearchTranslation.synonyms(registry, indexDefinition, synonymRegistry)
            .translate(operator);
    // NB: we are not directly comparing the Query objects here because TermAutomatonQuery.equals()
    // requires that the instance pointers be the same in Lucene 9.11. Logically these queries may
    // still be the same even if the instances are not identical.
    Assert.assertEquals(expected.getClass(), actual.getClass());
    Assert.assertEquals(expected.toString(), actual.toString());
  }

  @Test
  public void testPhraseSynonymsQuery() throws Exception {
    var operator =
        OperatorBuilder.phrase().path("fieldWithAnalyzer").query("fast car").synonyms("en").build();

    List<SynonymMappingDefinition> synonyms =
        SynonymMappingDefinitionBuilder.builder()
            .name("en")
            .analyzer("fieldAnalyzer")
            .synonymSourceDefinition("my_synonyms")
            .buildAsList();

    SearchIndexDefinition indexDefinition = getIndexDefinition(synonyms);
    AnalyzerRegistry registry = getAnalyzerRegistry();
    SynonymRegistry synonymRegistry =
        LuceneSynonymRegistry.create(registry, indexDefinition.getSynonymMap(), Optional.empty());

    List<String> equivalentSynonyms = List.of("fast", "quick");

    SynonymMapping.Builder builder =
        synonymRegistry.mappingBuilder(indexDefinition.getSynonymMap().get("en"));
    builder.addDocument(SynonymDocumentBuilder.equivalent(equivalentSynonyms));
    synonymRegistry.update("en", builder.build());

    MultiPhraseQuery.Builder multiPhraseQueryBuilder = new MultiPhraseQuery.Builder();
    multiPhraseQueryBuilder.add(
        new Term[] {
          new Term("$type:string/fieldWithAnalyzer", "fast"),
          new Term("$type:string/fieldWithAnalyzer", "quick"),
          // this duplication is done by Lucene QueryBuilder and is expected. See SynonymQueryUtil
          // for more information on how this query is built.
          new Term("$type:string/fieldWithAnalyzer", "fast"),
        });
    multiPhraseQueryBuilder.add(new Term("$type:string/fieldWithAnalyzer", "car"));

    var expected =
        BooleanComposer.should(
            multiPhraseQueryBuilder.build(),
            new BoostQuery(new PhraseQuery("$type:string/fieldWithAnalyzer", "fast", "car"), 2));

    LuceneSearchTranslation.synonyms(registry, indexDefinition, synonymRegistry)
        .assertTranslatedTo(operator, expected);
  }

  @Test
  public void testTextSynonymQueryGeneratesExplicitSynonyms() throws Exception {
    List<SynonymMappingDefinition> synonyms =
        SynonymMappingDefinitionBuilder.builder()
            .name("en")
            .analyzer("fieldAnalyzer")
            .synonymSourceDefinition("my_synonyms")
            .buildAsList();

    SearchIndexDefinition indexDefinition = getIndexDefinition(synonyms);
    AnalyzerRegistry registry = getAnalyzerRegistry();
    SynonymRegistry synonymRegistry =
        LuceneSynonymRegistry.create(registry, indexDefinition.getSynonymMap(), Optional.empty());

    List<String> inputs = List.of("fast", "quick", "rapid");
    List<String> outputs = List.of("something", "else");

    SynonymMapping.Builder builder =
        synonymRegistry.mappingBuilder(indexDefinition.getSynonymMap().get("en"));
    builder.addDocument(SynonymDocumentBuilder.explicit(inputs, outputs));
    synonymRegistry.update("en", builder.build());

    StringPathQuery spq =
        new StringPathQuery("fast", StringPathBuilder.fieldPath("fieldWithAnalyzer"));

    SearchQueryFactoryContext queryFactoryContext =
        new SearchQueryFactoryContext(
            registry,
            LuceneAnalyzer.queryAnalyzer(indexDefinition, registry),
            indexDefinition.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
            synonymRegistry,
            new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory()),
            FeatureFlags.getDefault());
    Analyzer analyzer =
        queryFactoryContext.getSynonymAnalyzer("en", spq.getPath(), Optional.empty());

    TokenStream queryGraph = analyzer.tokenStream("$type:string/fieldWithAnalyzer", spq.getQuery());

    CharTermAttribute charTermAttribute = queryGraph.addAttribute(CharTermAttribute.class);
    queryGraph.reset();

    List<String> iteratedTokens = new ArrayList<>();
    while (queryGraph.incrementToken()) {
      String token = charTermAttribute.toString();
      Assert.assertTrue(
          String.format(
              "tokenStream should generate synonyms but generated token \"%s\" instead", token),
          inputs.contains(token) || outputs.contains(token));
      iteratedTokens.add(token);
    }
    queryGraph.close();

    Assert.assertEquals(iteratedTokens, List.of("something", "else", "fast"));
  }

  @Test
  public void testTextSynonymQueryGeneratesEquivalentSynonyms() throws Exception {
    List<SynonymMappingDefinition> synonyms =
        SynonymMappingDefinitionBuilder.builder()
            .name("en")
            .analyzer("fieldAnalyzer")
            .synonymSourceDefinition("my_synonyms")
            .buildAsList();

    SearchIndexDefinition indexDefinition = getIndexDefinition(synonyms);
    AnalyzerRegistry registry = getAnalyzerRegistry();
    SynonymRegistry synonymRegistry =
        LuceneSynonymRegistry.create(registry, indexDefinition.getSynonymMap(), Optional.empty());

    List<String> equivalentSynonyms = List.of("fast", "quick", "rapid");

    SynonymMapping.Builder builder =
        synonymRegistry.mappingBuilder(indexDefinition.getSynonymMap().get("en"));
    builder.addDocument(SynonymDocumentBuilder.equivalent(equivalentSynonyms));
    synonymRegistry.update("en", builder.build());

    StringPathQuery spq =
        new StringPathQuery("fast", StringPathBuilder.fieldPath("fieldWithAnalyzer"));

    SearchQueryFactoryContext queryFactoryContext =
        new SearchQueryFactoryContext(
            registry,
            LuceneAnalyzer.queryAnalyzer(indexDefinition, registry),
            indexDefinition.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
            synonymRegistry,
            new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory()),
            FeatureFlags.getDefault());
    Analyzer analyzer =
        queryFactoryContext.getSynonymAnalyzer("en", spq.getPath(), Optional.empty());

    TokenStream queryGraph = analyzer.tokenStream("$type:string/fieldWithAnalyzer", spq.getQuery());
    CharTermAttribute charTermAttribute = queryGraph.addAttribute(CharTermAttribute.class);
    queryGraph.reset();

    List<String> iteratedTokens = new ArrayList<>();
    while (queryGraph.incrementToken()) {
      String token = charTermAttribute.toString();
      Assert.assertTrue(
          String.format("tokenStream should generate synonyms but generated %s instead", token),
          equivalentSynonyms.contains(token));
      iteratedTokens.add(token);
    }
    queryGraph.close();

    Assert.assertEquals(iteratedTokens, List.of("fast", "quick", "rapid", "fast"));
  }

  @Test
  public void testTextSynonymQueryEnglishBaseAnalyzer() throws Exception {
    FieldDefinition fieldWithEnglishAnalyzer =
        FieldDefinitionBuilder.builder()
            .string(
                StringFieldDefinitionBuilder.builder()
                    .analyzerName(StockAnalyzerNames.LUCENE_ENGLISH.getName())
                    .build())
            .build();

    DocumentFieldDefinition mappings =
        DocumentFieldDefinitionBuilder.builder()
            .field("fieldWithEnglishAnalyzer", fieldWithEnglishAnalyzer)
            .build();

    List<SynonymMappingDefinition> synonyms =
        SynonymMappingDefinitionBuilder.builder()
            .name("en")
            .analyzer(StockAnalyzerNames.LUCENE_ENGLISH.getName())
            .synonymSourceDefinition("my_synonyms")
            .buildAsList();

    SearchIndexDefinition indexDefinition =
        SearchIndexDefinitionBuilder.builder()
            .defaultMetadata()
            .mappings(mappings)
            .synonyms(synonyms)
            .build();
    AnalyzerRegistry registry = getAnalyzerRegistry();

    List<String> equivalentSynonyms = List.of("fast", "quick");

    SynonymRegistry synonymRegistry =
        LuceneSynonymRegistry.create(registry, indexDefinition.getSynonymMap(), Optional.empty());
    SynonymMapping.Builder builder =
        synonymRegistry.mappingBuilder(indexDefinition.getSynonymMap().get("en"));
    builder.addDocument(SynonymDocumentBuilder.equivalent(equivalentSynonyms));
    synonymRegistry.update("en", builder.build());

    SearchQueryFactoryContext queryFactoryContext =
        new SearchQueryFactoryContext(
            registry,
            LuceneAnalyzer.queryAnalyzer(indexDefinition, registry),
            indexDefinition.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
            synonymRegistry,
            new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory()),
            FeatureFlags.getDefault());

    StringPathQuery spq =
        new StringPathQuery("fasts", StringPathBuilder.fieldPath("fieldWithEnglishAnalyzer"));
    Analyzer analyzer =
        queryFactoryContext.getSynonymAnalyzer("en", spq.getPath(), Optional.empty());

    TokenStream queryGraph =
        analyzer.tokenStream("$type:string/fieldWithEnglishAnalyzer", spq.getQuery());
    CharTermAttribute charTermAttribute = queryGraph.addAttribute(CharTermAttribute.class);

    queryGraph.reset();
    while (queryGraph.incrementToken()) {
      String token = charTermAttribute.toString();
      Assert.assertTrue(
          String.format("tokenStream should generate synonyms but generated %s instead", token),
          equivalentSynonyms.contains(token));
    }
    queryGraph.close();
  }

  @Test
  public void testSynonymMapDuplicateEntries() throws Exception {
    List<SynonymMappingDefinition> synonyms =
        List.of(
            SynonymMappingDefinitionBuilder.builder()
                .name("normal")
                .analyzer("fieldAnalyzer")
                .synonymSourceDefinition("my_synonyms")
                .build(),
            SynonymMappingDefinitionBuilder.builder()
                .name("withDuplicates")
                .analyzer("fieldAnalyzer")
                .synonymSourceDefinition("my_synonyms")
                .build());

    SearchIndexDefinition indexDefinition = getIndexDefinition(synonyms);
    AnalyzerRegistry registry = getAnalyzerRegistry();
    SynonymRegistry synonymRegistry =
        LuceneSynonymRegistry.create(registry, indexDefinition.getSynonymMap(), Optional.empty());

    List<String> equivalentSynonyms = List.of("fast", "quick");

    SynonymMapping.Builder builder =
        synonymRegistry.mappingBuilder(indexDefinition.getSynonymMap().get("normal"));
    builder.addDocument(SynonymDocumentBuilder.equivalent(equivalentSynonyms));
    synonymRegistry.update("normal", builder.build());

    SynonymMapping.Builder duplicateBuilder =
        synonymRegistry.mappingBuilder(indexDefinition.getSynonymMap().get("withDuplicates"));
    duplicateBuilder.addDocument(SynonymDocumentBuilder.equivalent(equivalentSynonyms));
    duplicateBuilder.addDocument(SynonymDocumentBuilder.equivalent(equivalentSynonyms));
    synonymRegistry.update("withDuplicates", duplicateBuilder.build());

    SearchQueryFactoryContext queryFactoryContext =
        new SearchQueryFactoryContext(
            registry,
            LuceneAnalyzer.queryAnalyzer(indexDefinition, registry),
            indexDefinition.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
            synonymRegistry,
            new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory()),
            FeatureFlags.getDefault());

    StringPathQuery spq =
        new StringPathQuery("fast", StringPathBuilder.fieldPath("fieldWithAnalyzer"));

    Analyzer analyzer =
        queryFactoryContext.getSynonymAnalyzer("normal", spq.getPath(), Optional.empty());
    TokenStream queryGraph = analyzer.tokenStream("$type:string/fieldWithAnalyzer", spq.getQuery());
    TokenStreamToTermAutomatonQuery termAutomatonQuery = new TokenStreamToTermAutomatonQuery();
    Query query = termAutomatonQuery.toQuery("$type:string/fieldWithAnalyzer", queryGraph);

    Analyzer analyzerWithDuplicates =
        queryFactoryContext.getSynonymAnalyzer("withDuplicates", spq.getPath(), Optional.empty());
    TokenStream queryGraphWithDuplicates =
        analyzerWithDuplicates.tokenStream("$type:string/fieldWithAnalyzer", spq.getQuery());
    TokenStreamToTermAutomatonQuery termAutomatonQueryWithoutDuplicates =
        new TokenStreamToTermAutomatonQuery();
    Query queryWithDuplicates =
        termAutomatonQueryWithoutDuplicates.toQuery(
            "$type:string/fieldWithAnalyzer", queryGraphWithDuplicates);

    // NB: lucene queries are not reliably equality comparable, and TermAutomatonQuery in particular
    // does not seem to support equality comparison.
    Assert.assertEquals(
        "synonym map with duplicate entries should yield same query as synonym map without"
            + " duplicates",
        query.toString(),
        queryWithDuplicates.toString());
  }

  @Test
  public void testEmptySynonymMapGeneratesRegularTextQuery() throws Exception {
    List<SynonymMappingDefinition> synonyms =
        SynonymMappingDefinitionBuilder.builder()
            .name("en")
            .analyzer("fieldAnalyzer")
            .synonymSourceDefinition("my_synonyms")
            .buildAsList();

    SearchIndexDefinition indexDefinition = getIndexDefinition(synonyms);
    AnalyzerRegistry registry = getAnalyzerRegistry();
    SynonymRegistry synonymRegistry =
        LuceneSynonymRegistry.create(registry, indexDefinition.getSynonymMap(), Optional.empty());
    synonyms.forEach(synonymRegistry::clear);

    SearchQueryFactoryContext queryFactoryContext =
        new SearchQueryFactoryContext(
            registry,
            LuceneAnalyzer.queryAnalyzer(indexDefinition, registry),
            indexDefinition.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
            synonymRegistry,
            new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory()),
            FeatureFlags.getDefault());

    StringPathQuery spq =
        new StringPathQuery("fast", StringPathBuilder.fieldPath("fieldWithAnalyzer"));
    Analyzer synonymAnalyzer =
        queryFactoryContext.getSynonymAnalyzer("en", spq.getPath(), Optional.empty());
    TokenStream queryGraph =
        synonymAnalyzer.tokenStream("$type:string/fieldWithEnglishAnalyzer", spq.getQuery());
    CharTermAttribute charTermAttribute = queryGraph.addAttribute(CharTermAttribute.class);

    @Var boolean firstToken = true;
    queryGraph.reset();
    while (queryGraph.incrementToken()) {
      String token = charTermAttribute.toString();
      Assert.assertEquals(
          String.format("tokenStream should generate synonyms but generated %s instead", token),
          "fast",
          token);
      Assert.assertTrue(firstToken);
      firstToken = false;
    }
    queryGraph.close();
  }

  static IndexMetricsUpdater.QueryingMetricsUpdater queryMetrics() {
    return new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory());
  }

  @Test
  public void testQueryWithAllStopWords() throws Exception {
    SearchOperator definition = OperatorBuilder.search().path("title").query("the a and").build();

    SearchIndexDefinition indexDefinition =
        SearchIndexDefinitionBuilder.builder()
            .indexId(new ObjectId())
            .name("default")
            .database("mock_database")
            .lastObservedCollectionName("mock_collection")
            .collectionUuid(UUID.randomUUID())
            .dynamicMapping()
            .analyzerName("lucene.english")
            .build();
    AnalyzerRegistry analyzerRegistry = AnalyzerRegistryBuilder.empty();
    SynonymRegistry synonymRegistry = SynonymRegistryBuilder.empty();
    LuceneSearchQueryFactoryDistributor factory =
        LuceneSearchQueryFactoryDistributor.create(
            indexDefinition,
            IndexFormatVersion.CURRENT,
            analyzerRegistry,
            synonymRegistry,
            queryMetrics(),
            false,
            FeatureFlags.getDefault());

    Query expected = new BooleanQuery.Builder().build();
    IndexReader reader = DirectoryReader.open(directory);
    Query result = factory.createQuery(definition, reader, DEFAULT_OPTIONS);
    Assert.assertEquals("testQueryWithAllStopWords", expected, result);
  }

  @Test
  public void testExplainQuerySimple() throws InvalidQueryException, IOException {
    SearchIndexDefinition indexDefinition =
        SearchIndexDefinitionBuilder.builder().defaultMetadata().dynamicMapping().build();
    LuceneSearchQueryFactoryDistributor factory =
        LuceneSearchQueryFactoryDistributor.create(
            indexDefinition,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.getDefault());

    Operator termOperator = OperatorBuilder.term().path("title").query("God FaThers").build();
    WrappedQuery expected =
        new WrappedQuery(new TermQuery(new Term("$type:string/title", "god fathers")));
    try (var reader = DirectoryReader.open(directory)) {
      Query result = factory.createSearchExplainQuery(termOperator, reader, DEFAULT_OPTIONS);
      Assert.assertEquals("TermQuery should be wrapped along with an operator", expected, result);
    }
  }

  @Test
  public void groupedFacetExplainUsesAuthoredSelectionPaths() throws Exception {
    var parsed =
        (CollectorQuery)
            SearchQuery.fromBson(
                BsonDocument.parse(
                    """
                    {facet:{operator:{compound:{must:[{compound:{filter:[
                      {equals:{path:'v',value:1,doesNotAffect:'bins'}},
                      {equals:{path:'v',value:2,doesNotAffect:'bins'}},{exists:{path:'_id'}},
                      {exists:{path:'_id'}}]}}]}},
                      facets:{bins:{type:'number',path:'v',boundaries:[0,3]}}}}
                    """));
    var source = (FacetCollector) parsed.collector();
    var index = SearchIndexDefinitionBuilder.builder().defaultMetadata().dynamicMapping().build();
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.getDefault());
    try (var reader = DirectoryReader.open(directory)) {
      var grouped = source.withGenericDrillSideways(true);
      var root =
          (WrappedQuery)
              factory.createSearchExplainQuery(
                  grouped.operator(),
                  reader,
                  Optional.empty(),
                  DEFAULT_OPTIONS,
                  Optional.empty(),
                  Optional.empty(),
                  Optional.of(source.operator()),
                  grouped.drillSidewaysInfo().orElseThrow().rewrittenSources());
      var authoredCompound =
          (WrappedQuery) ((BooleanQuery) root.getQuery()).clauses().getFirst().query();
      assertThat(authoredCompound.getOperatorPath()).hasValue(FieldPath.parse("compound.must"));
      var clauses = ((BooleanQuery) authoredCompound.getQuery()).clauses();
      var choice = (WrappedQuery) clauses.getFirst().query();
      assertThat(choice.getOperatorPath()).isEmpty();
      var choices = ((BooleanQuery) choice.getQuery()).clauses();
      for (int i = 0; i < 2; i++) {
        assertThat(((WrappedQuery) choices.get(i).query()).getOperatorPath())
            .hasValue(FieldPath.parse("compound.must.compound.filter[" + i + "]"));
      }
      for (int i = 1; i < 3; i++) {
        assertThat(((WrappedQuery) clauses.get(i).query()).getOperatorPath())
            .hasValue(FieldPath.parse("compound.must.compound.filter[" + (i + 1) + "]"));
      }
    }
  }

  @Test
  public void groupedFacetExplainRetainsHasAncestorLeafPositions() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{lots:{type:'embeddedDocuments',dynamic:true,fields:{
              rows:{type:'embeddedDocuments',dynamic:true,storedSource:true}}}}}
            """));
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            SearchIndexDefinition.fromBson(definition),
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.withQueryFeaturesEnabled());
    var parsed =
        (CollectorQuery)
            SearchQuery.fromBson(
                BsonDocument.parse(
                    """
                    {returnStoredSource:true,returnScope:{path:'lots.rows'},
                     facet:{operator:{compound:{filter:[
                       {equals:{path:'lots.rows.n',value:1,doesNotAffect:'f'}},
                       {equals:{path:'lots.rows.n',value:2,doesNotAffect:'f'}}],
                       must:[{hasAncestor:{ancestorPath:'lots',operator:{compound:{must:[
                         {exists:{path:'lots.q'}},{exists:{path:'lots.q'}}]}}}}]}},
                       facets:{f:{type:'number',path:'lots.rows.n',boundaries:[0,3]}}}}
                    """),
                DEFAULT_OPTIONS,
                new SearchQueryParseOptions(false, false, true, true));
    var source = (FacetCollector) parsed.collector();
    var planned = source.withGenericDrillSideways(true);
    try (var reader = DirectoryReader.open(directory)) {
      var compiled =
          factory.createSearchExplainQuery(
              planned.operator(),
              reader,
              parsed.returnScope(),
              DEFAULT_OPTIONS,
              Optional.empty(),
              Optional.empty(),
              Optional.of(source.operator()),
              planned.drillSidewaysInfo().orElseThrow().rewrittenSources());
      var paths = new ArrayList<FieldPath>();
      compiled.visit(
          new QueryVisitor() {
            @Override
            public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
              if (parent instanceof WrappedQuery wrapped) {
                wrapped.getOperatorPath().ifPresent(paths::add);
              }
              return this;
            }
          });
      assertThat(paths)
          .containsAtLeast(
              FieldPath.parse("compound.must.compound.must[0]"),
              FieldPath.parse("compound.must.compound.must[1]"));
    }
  }

  @Test
  public void testExplainQueryCompound() throws InvalidQueryException, IOException {
    SearchIndexDefinition indexDefinition =
        SearchIndexDefinitionBuilder.builder().defaultMetadata().dynamicMapping().build();
    LuceneSearchQueryFactoryDistributor factory =
        LuceneSearchQueryFactoryDistributor.create(
            indexDefinition,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            FeatureFlags.getDefault());

    // Operator for inner BooleanQuery
    Operator termOperator = OperatorBuilder.term().path("title").query("Harry Potter").build();
    Operator innerBoolOperator =
        OperatorBuilder.compound().should(termOperator).filter(termOperator).build();

    // Inner BooleanQuery
    TermQuery termQuery = new TermQuery(new Term("$type:string/title", "harry potter"));
    WrappedQuery innerQuery =
        new WrappedQuery(
            new BooleanQuery.Builder()
                .add(
                    shouldClause(
                        new WrappedQuery(
                            termQuery,
                            Optional.of(
                                FieldPath.fromParts("compound", "filter", "compound", "should")))))
                .add(
                    filterClause(
                        new WrappedQuery(
                            termQuery,
                            Optional.of(
                                FieldPath.fromParts("compound", "filter", "compound", "filter")))))
                .build(),
            Optional.of(FieldPath.fromParts("compound", "filter")));

    Operator outerBoolOperator = OperatorBuilder.compound().filter(innerBoolOperator).build();

    WrappedQuery expected =
        new WrappedQuery(new BooleanQuery.Builder().add(filterClause(innerQuery)).build());
    try (var reader = DirectoryReader.open(directory)) {
      Query result = factory.createSearchExplainQuery(outerBoolOperator, reader, DEFAULT_OPTIONS);
      Assert.assertEquals(
          "Each lucene query should be wrapped along with it's corresponding operator",
          expected,
          result);

      assertThat(result).isInstanceOf(WrappedQuery.class);
    }
  }

  /**
   * Pins the optimizer wiring contract for the explain entry point: {@code
   * createSearchExplainQuery} must run the operator tree through {@link
   * com.xgen.mongot.index.query.optimizer.QueryOptimizer#optimize} exactly like {@code
   * createQuery}, so explain reports the plan that would execute and rule firings can surface as
   * {@code optimizerRulesFired}.
   */
  @Test
  public void createSearchExplainQuery_queryOptimizerEnabled_invokesOptimizer() throws Exception {
    IndexMetricsUpdater.QueryingMetricsUpdater metrics = queryMetrics();
    LuceneSearchQueryFactoryDistributor factory = factoryWithQueryOptimizerEnabled(metrics);

    Operator termOperator = OperatorBuilder.term().path("title").query("godfather").build();

    double before = metrics.getOptimizerInvocations().count();
    try (var reader = DirectoryReader.open(directory)) {
      factory.createSearchExplainQuery(termOperator, reader, Optional.empty(), DEFAULT_OPTIONS);
    }
    Assert.assertEquals(
        "QueryOptimizer.optimize must be invoked from the createSearchExplainQuery entry point",
        before + 1.0,
        metrics.getOptimizerInvocations().count(),
        0.0);
  }

  /**
   * Companion pin for the execution entry point: the public {@code createQuery} overload must
   * invoke the optimizer once per call.
   */
  @Test
  public void createQuery_queryOptimizerEnabled_invokesOptimizer() throws Exception {
    IndexMetricsUpdater.QueryingMetricsUpdater metrics = queryMetrics();
    LuceneSearchQueryFactoryDistributor factory = factoryWithQueryOptimizerEnabled(metrics);

    Operator termOperator = OperatorBuilder.term().path("title").query("godfather").build();

    double before = metrics.getOptimizerInvocations().count();
    try (var reader = DirectoryReader.open(directory)) {
      factory.createQuery(termOperator, reader, Optional.empty(), DEFAULT_OPTIONS);
    }
    Assert.assertEquals(
        "QueryOptimizer.optimize must be invoked from the createQuery entry point",
        before + 1.0,
        metrics.getOptimizerInvocations().count(),
        0.0);
  }

  private static LuceneSearchQueryFactoryDistributor factoryWithQueryOptimizerEnabled(
      IndexMetricsUpdater.QueryingMetricsUpdater metrics) {
    DynamicFeatureFlagConfig config =
        new DynamicFeatureFlagConfig(
            DynamicFeatureFlags.QUERY_OPTIMIZER.getName(),
            DynamicFeatureFlagConfig.Phase.ENABLED,
            List.of(),
            List.of(),
            0,
            DynamicFeatureFlagConfig.Scope.GROUP);
    DynamicFeatureFlagRegistry dffRegistry =
        new DynamicFeatureFlagRegistry(
            Optional.of(List.of(config)),
            Optional.empty(),
            Optional.of(new ObjectId()),
            Optional.empty());
    SearchIndexDefinition indexDefinition =
        SearchIndexDefinitionBuilder.builder().defaultMetadata().dynamicMapping().build();
    return LuceneSearchQueryFactoryDistributor.create(
        indexDefinition,
        IndexFormatVersion.CURRENT,
        AnalyzerRegistryBuilder.empty(),
        SynonymRegistryBuilder.empty(),
        metrics,
        false,
        FeatureFlags.getDefault(),
        dffRegistry);
  }

  /**
   * Tests QueryStringDefinition to Lucene Query.
   *
   * @throws Exception Exception
   */
  @Test
  public void testQueryStringDefinition() throws Exception {
    QueryStringOperator definition =
        OperatorBuilder.queryString().defaultPath("a").query("foo AND bar").build();

    SearchIndexDefinition indexDefinition = SearchIndexDefinitionBuilder.VALID_INDEX;
    AnalyzerRegistry analyzerRegistry = AnalyzerRegistryBuilder.empty();
    LuceneSynonymRegistry synonymRegistry =
        LuceneSynonymRegistry.create(
            analyzerRegistry, indexDefinition.getSynonymMap(), Optional.empty());

    LuceneSearchQueryFactoryDistributor factory =
        LuceneSearchQueryFactoryDistributor.create(
            indexDefinition,
            IndexFormatVersion.CURRENT,
            analyzerRegistry,
            synonymRegistry,
            queryMetrics(),
            false,
            FeatureFlags.getDefault());
    IndexReader reader = DirectoryReader.open(directory);
    Query result = factory.createQuery(definition, reader, DEFAULT_OPTIONS);
    Assert.assertEquals("+$type:string/a:foo +$type:string/a:bar", result.toString());
  }

  @Test
  public void testInWithSingleValueTranslatesToEquals() throws Exception {
    InOperator definition = OperatorBuilder.in().path("title").strings(List.of("foo")).build();
    var indexQuery =
        new ConstantScoreQuery(new TermQuery(new Term("$type:token/title", new BytesRef("foo"))));
    var docValuesQuery =
        SortedSetDocValuesField.newSlowExactQuery("$type:token/title", new BytesRef("foo"));

    var expected = new IndexOrDocValuesQuery(indexQuery, docValuesQuery);

    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testInWithSingleObjectIdTranslatesToEquals() throws Exception {
    ObjectId objId = new ObjectId("507f1f77bcf86cd799439011");
    InOperator definition = OperatorBuilder.in().path("objId").objectIds(List.of(objId)).build();
    var expected =
        new ConstantScoreQuery(
            new TermQuery(new Term("$type:objectId/objId", new BytesRef(objId.toByteArray()))));

    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testInWithSingleValueAndMultiplePathsDoesNotDelegateToEquals() throws Exception {
    InOperator definition =
        OperatorBuilder.in().paths(List.of("title", "description")).strings(List.of("foo")).build();

    var fooBytes = List.of(new BytesRef("foo"));

    var titleQuery =
        new IndexOrDocValuesQuery(
            new TermInSetQuery("$type:token/title", fooBytes),
            SortedSetDocValuesField.newSlowSetQuery("$type:token/title", fooBytes));
    var descriptionQuery =
        new IndexOrDocValuesQuery(
            new TermInSetQuery("$type:token/description", fooBytes),
            SortedSetDocValuesField.newSlowSetQuery("$type:token/description", fooBytes));

    var expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(titleQuery, BooleanClause.Occur.SHOULD)
                .add(descriptionQuery, BooleanClause.Occur.SHOULD)
                .build());

    LuceneSearchTranslation.get().assertTranslatedTo(definition, expected);
  }

  @Test
  public void testTooComplexToDeterminizeExceptionThrowsInvalidQueryException() throws Exception {
    Random random = new Random(0);
    var operator =
        OperatorBuilder.wildcard()
            .query(
                RandomStringUtils.random(10000, Ascii.SPACE, Ascii.DEL, false, false, null, random))
            .path("title")
            .allowAnalyzedField(true)
            .build();
    Exception e =
        Assert.assertThrows(
            InvalidQueryException.class, () -> LuceneSearchTranslation.get().translate(operator));
    String msg = e.getMessage();
    Assert.assertTrue(msg.contains("Determinizing the automaton would require too much work"));
  }

  @Test
  public void testOmitSearchDocumentResultsWrapsQueryInConstantScore() throws Exception {
    TextOperator definition = OperatorBuilder.text().path("title").query("placeholder").build();

    SearchIndexDefinition indexDefinition =
        SearchIndexDefinitionBuilder.builder()
            .indexId(new ObjectId())
            .name("default")
            .database("mock_database")
            .lastObservedCollectionName("mock_collection")
            .collectionUuid(UUID.randomUUID())
            .dynamicMapping()
            .analyzerName("lucene.english")
            .build();

    AnalyzerRegistry analyzerRegistry = AnalyzerRegistryBuilder.empty();
    SynonymRegistry synonymRegistry = SynonymRegistryBuilder.empty();
    LuceneSearchQueryFactoryDistributor factory =
        LuceneSearchQueryFactoryDistributor.create(
            indexDefinition,
            IndexFormatVersion.CURRENT,
            analyzerRegistry,
            synonymRegistry,
            queryMetrics(),
            false,
            FeatureFlags.getDefault());

    IndexReader reader = DirectoryReader.open(directory);

    Query expected =
        factory.createQuery(
            definition,
            reader,
            QueryOptimizationFlagsBuilder.builder().omitSearchDocumentResults(false).build());
    Query result =
        factory.createQuery(
            definition,
            reader,
            QueryOptimizationFlagsBuilder.builder().omitSearchDocumentResults(true).build());
    // should return same query wrapped in a ConstantScoreQuery
    assertThat(result).isEqualTo(new ConstantScoreQuery(expected));
  }

  @Test
  public void testOmitSearchDocumentResultsCreatesEmptySort() throws Exception {
    SearchIndexDefinition indexDefinition =
        SearchIndexDefinitionBuilder.builder()
            .indexId(new ObjectId())
            .name("default")
            .database("mock_database")
            .lastObservedCollectionName("mock_collection")
            .collectionUuid(UUID.randomUUID())
            .dynamicMapping()
            .analyzerName("lucene.english")
            .build();

    AnalyzerRegistry analyzerRegistry = AnalyzerRegistryBuilder.empty();
    SynonymRegistry synonymRegistry = SynonymRegistryBuilder.empty();
    LuceneSearchQueryFactoryDistributor factory =
        LuceneSearchQueryFactoryDistributor.create(
            indexDefinition,
            IndexFormatVersion.CURRENT,
            analyzerRegistry,
            synonymRegistry,
            queryMetrics(),
            false,
            FeatureFlags.getDefault());

    SortSpec sortSpec =
        SortSpecBuilder.builder()
            .sortField(
                SortFieldBuilder.builder()
                    .path("foo")
                    .sortOption(UserFieldSortOptions.DEFAULT_ASC)
                    .build())
            .sortField(
                SortFieldBuilder.builder()
                    .path("bar")
                    .sortOption(UserFieldSortOptions.DEFAULT_DESC)
                    .build())
            .buildSort();

    FieldToSortableTypesMapping mapping =
        new FieldToSortableTypesMapping(
            ImmutableSetMultimap.of(
                FieldPath.newRoot("foo"),
                FieldName.TypeField.NUMBER_INT64_V2,
                FieldPath.newRoot("bar"),
                FieldName.TypeField.TOKEN),
            ImmutableMap.of());

    assertThat(
            factory.createSort(
                Optional.of(sortSpec),
                Optional.empty(),
                mapping,
                Optional.empty(),
                QueryOptimizationFlagsBuilder.builder().omitSearchDocumentResults(true).build(),
                Optional.empty(),
                /* sortDrivesAggregation= */ false,
                /* reader= */ null,
                /* scopedSortEnabled= */ false))
        .isEmpty();

    // first/last read the sort to pick each bucket's winner, which is meta output, so $searchMeta
    // still has to build it (CLOUDP-425978).
    assertThat(
            factory.createSort(
                Optional.of(sortSpec),
                Optional.empty(),
                mapping,
                Optional.empty(),
                QueryOptimizationFlagsBuilder.builder().omitSearchDocumentResults(true).build(),
                Optional.empty(),
                /* sortDrivesAggregation= */ true,
                /* reader= */ null,
                /* scopedSortEnabled= */ false))
        .isPresent();
  }

  @Test
  public void createSort_scopedSortWithFlagOff_rejected() {
    var exception =
        Assert.assertThrows(
            InvalidQueryException.class,
            () -> createScopedSort(scopedMapping(FieldName.TypeField.NUMBER_INT64_V2), false));
    assertThat(exception).hasMessageThat().contains("not currently supported");
  }

  @Test
  public void createSort_scopedSortUnsupportedType_rejected() {
    // Flag on, but objectId is not a supported scoped-sort type (number/date/token only).
    var exception =
        Assert.assertThrows(
            InvalidQueryException.class,
            () -> createScopedSort(scopedMapping(FieldName.TypeField.OBJECT_ID), true));
    assertThat(exception).hasMessageThat().contains("mixed sortable types");
  }

  @Test
  public void createSort_scopedAnalyzedStringWithoutSortableMapping_rejected() throws Exception {
    var factory = scopedSortTestFactory(Representation.INT64);
    var scope =
        new EmbeddedSortScope(
            FieldPath.parse("variants"),
            BsonDocument.parse("{\"exists\": {\"path\": \"variants.description\"}}"));
    SortSpec sortSpec =
        SortSpecBuilder.builder()
            .sortField(
                SortFieldBuilder.builder()
                    .path("variants.description")
                    .sortOption(
                        new UserFieldSortOptions(
                            SortOrder.ASC,
                            SortSelector.MIN,
                            NullEmptySortPosition.LOWEST,
                            Optional.of(scope)))
                    .build())
            .buildSort();
    try (IndexReader reader = new MultiReader()) {
      var exception =
          Assert.assertThrows(
              InvalidQueryException.class,
              () ->
                  factory.createSort(
                      Optional.of(sortSpec),
                      Optional.empty(),
                      scopedMapping(),
                      Optional.empty(),
                      DEFAULT_OPTIONS,
                      Optional.empty(),
                      false,
                      reader,
                      true));

      assertThat(exception)
          .hasMessageThat()
          .contains(
              "field 'variants.description' is not indexed as sortable under scope 'variants'");
    }
  }

  @Test
  public void createSort_emptyPartition_usesInt64Schema() throws Exception {
    Sort sort = createScopedSort(scopedMapping(), true);

    assertThat(sort.getSort()[0]).isInstanceOf(EmbeddedScopedLongSort.class);
  }

  @Test
  public void createSort_emptyPartition_usesDoubleSchema() throws Exception {
    Sort sort =
        createScopedSort(scopedMapping(), true, Representation.DOUBLE, Optional.empty(), false);

    assertThat(sort.getSort()[0]).isInstanceOf(EmbeddedScopedDoubleSort.class);
  }

  @Test
  public void createSort_nullOnlyPartition_usesNumericSchema() throws Exception {
    Sort sort = createScopedSort(scopedMapping(FieldName.TypeField.NULL), true);

    assertThat(sort.getSort()[0]).isInstanceOf(EmbeddedScopedLongSort.class);
  }

  @Test
  public void createSort_scopedSingleType_selectsExplicitNullButSkipsMissingChildren()
      throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{_id:{type:'number'},items:{type:'embeddedDocuments',fields:{
              take:{type:'number'},i:{type:'number',representation:'int64'},
              n:{type:'number'},d:{type:'date'},s:{type:'token'}}}}}
            """));
    var index = SearchIndexDefinition.fromBson(definition);
    var flags = FeatureFlags.withQueryFeaturesEnabled();
    var factory =
        LuceneSearchQueryFactoryDistributor.create(
            index,
            IndexFormatVersion.CURRENT,
            AnalyzerRegistryBuilder.empty(),
            SynonymRegistryBuilder.empty(),
            queryMetrics(),
            false,
            flags);
    try (var analyzer = new KeywordAnalyzer();
        var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig(analyzer))) {
      var policy =
          DefaultIndexingPolicy.create(
              analyzer,
              index.createFieldDefinitionResolver(IndexFormatVersion.CURRENT),
              new IndexMetricsUpdater.IndexingMetricsUpdater(
                  SearchIndex.mockMetricsFactory(), IndexDefinition.Type.SEARCH),
              flags);
      // Null can occur inside one matching child or alongside another matching child. Neither
      // a missing field nor an explicit null on a nonmatching child contributes a value.
      for (String json :
          List.of(
              "{_id:1,items:[{take:1,i:[null,4],n:[null,4],d:[null,new Date(4)],s:[null,'d']}]}",
              "{_id:2,items:[{take:1,i:null,n:null,d:null,s:null},"
                  + "{take:1,i:7,n:7,d:new Date(7),s:'g'}]}",
              "{_id:3,items:[{take:1,i:1,n:1,d:new Date(1),s:'a'}]}",
              "{_id:4,items:[{take:1},{i:null,n:null,d:null,s:null},"
                  + "{take:1,i:9,n:9,d:new Date(9),s:'i'}]}")) {
        var source = BsonDocument.parse(json);
        var block =
            policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(source.get("_id")));
        BsonDocumentProcessor.process(BsonUtils.documentToRaw(source), block);
        writer.addDocuments(block.buildBlock());
      }
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var mapping = FieldToSortableTypesMapping.create(reader);
        var parents =
            new TermQuery(new Term(FieldName.MetaField.EMBEDDED_ROOT.getLuceneFieldName(), "T"));
        record Scenario(String options, List<Integer> ids, List<BsonValue> nullKeys) {}
        var scenarios =
            List.of(
                new Scenario(
                    "order:1,noData:'lowest'",
                    List.of(1, 2, 3, 4),
                    List.of(BsonUtils.MIN_KEY, BsonUtils.MIN_KEY)),
                new Scenario(
                    "order:-1,noData:'highest'",
                    List.of(1, 2, 4, 3),
                    List.of(BsonUtils.MAX_KEY, BsonUtils.MAX_KEY)),
                new Scenario("order:1,noData:'highest'", List.of(3, 1, 2, 4), List.of()),
                new Scenario("order:-1,noData:'lowest'", List.of(4, 2, 1, 3), List.of()));
        for (String key : List.of("i", "n", "d", "s")) {
          for (var scenario : scenarios) {
            var stage =
                BsonDocument.parse(
                    """
                    {exists:{path:'_id'},sort:{'items.%s':{%s,
                      embeddedDocument:{path:'items',operator:{exists:{path:'items.take'}}}},_id:1}}
                    """
                        .formatted(key, scenario.options()));
            var spec =
                SearchQuery.fromBson(
                        stage,
                        DEFAULT_OPTIONS,
                        new SearchQueryParseOptions(false, false, true, true))
                    .sortSpec()
                    .orElseThrow();
            // Inversion for last and backward pagination changes order but preserves selection.
            for (boolean invert : List.of(false, true)) {
              var sort =
                  factory
                      .createSort(
                          Optional.of(invert ? spec.invert() : spec),
                          Optional.empty(),
                          mapping,
                          Optional.empty(),
                          DEFAULT_OPTIONS,
                          Optional.empty(),
                          false,
                          reader,
                          true)
                      .orElseThrow();
              var ids = new ArrayList<Integer>();
              var nullKeys = new ArrayList<BsonValue>();
              for (var hit : searcher.search(parents, 4, sort).scoreDocs) {
                var fields = ((FieldDoc) hit).fields;
                ids.add(((BsonValue) fields[1]).asNumber().intValue());
                if (BsonUtils.MIN_KEY.equals(fields[0]) || BsonUtils.MAX_KEY.equals(fields[0])) {
                  nullKeys.add((BsonValue) fields[0]);
                }
              }
              var check = assertWithMessage("sort %s, inverted %s", stage, invert);
              check.that(ids).isEqualTo(invert ? scenario.ids().reversed() : scenario.ids());
              check.that(nullKeys).isEqualTo(scenario.nullKeys());
            }
          }
        }
      }
    }
  }

  @Test
  public void createSort_scopedSort_recordsChildEvaluationMetricsOnce() throws Exception {
    FieldPath path = FieldPath.parse("variants.price");
    FieldPath scope = FieldPath.parse("variants");
    IndexMetricsUpdater.QueryingMetricsUpdater metrics = queryMetrics();
    // The scope operator is exists(variants.inStock): a child matches when it is at the scope's
    // nesting level and records that field in the fieldNames meta-field.
    Document matching = new Document();
    matching.add(
        new StringField(
            FieldName.MetaField.EMBEDDED_PATH.getLuceneFieldName(),
            scope.toString(),
            Field.Store.NO));
    matching.add(
        new StringField(
            FieldName.MetaField.FIELD_NAMES.getLuceneFieldName(),
            "variants.inStock",
            Field.Store.NO));
    matching.add(
        new SortedNumericDocValuesField(
            FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(path, Optional.of(scope)), 5));
    Document other = new Document();
    other.add(
        new StringField(
            FieldName.MetaField.EMBEDDED_PATH.getLuceneFieldName(),
            scope.toString(),
            Field.Store.NO));
    other.add(
        new SortedNumericDocValuesField(
            FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(path, Optional.of(scope)), 7));

    try (Directory index = new ByteBuffersDirectory();
        IndexWriter indexWriter = new IndexWriter(index, new IndexWriterConfig())) {
      indexWriter.addDocuments(List.of(matching, other, new Document()));
      indexWriter.forceMerge(1);
      try (DirectoryReader reader = DirectoryReader.open(indexWriter)) {
        Sort sort = createScopedSort(scopedMapping(), true, reader, metrics);
        LeafReaderContext leaf = reader.leaves().getFirst();

        // Drive the comparator so the scoped child bitset is actually materialized; building the
        // SortField alone does no per-segment work.
        sort.getSort()[0].getComparator(1, Pruning.NONE).getLeafComparator(leaf);
        sort.getSort()[0].getComparator(1, Pruning.NONE).getLeafComparator(leaf);

        // One matching child, counted once despite two leaf comparators over the same segment.
        assertThat(metrics.getScopedSortMatchingChildrenPerSegment().count()).isEqualTo(1);
        assertThat(metrics.getScopedSortMatchingChildrenPerSegment().totalAmount()).isEqualTo(1.0);
        assertThat(metrics.getScopedSortChildEvaluationLatencyTimer().count()).isEqualTo(1);
      }
    }
  }

  @Test
  public void createSort_selectiveParentQuery_recordsSegmentCandidates() throws Exception {
    ParentQueryMetrics result = runScopedSortForParent("selected");

    assertThat(result.rootCount()).isEqualTo(1);
    assertThat(result.sampleCount()).isEqualTo(1);
    // Only two children belong to the matched parent; the segment has five scope matches.
    assertThat(result.matchingChildren()).isEqualTo(5.0);
  }

  @Test
  public void createSort_noMatchingParents_recordsCandidatesWhenBitsetMaterializes()
      throws Exception {
    ParentQueryMetrics result = runScopedSortForParent("absent");

    assertThat(result.rootCount()).isEqualTo(0);
    assertThat(result.sampleCount()).isEqualTo(1);
    assertThat(result.matchingChildren()).isEqualTo(5.0);
  }

  private record ParentQueryMetrics(long rootCount, long sampleCount, double matchingChildren) {}

  private static ParentQueryMetrics runScopedSortForParent(String parent) throws Exception {
    var metrics = queryMetrics();
    try (Directory index = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(index, new IndexWriterConfig())) {
      writer.addDocuments(List.of(metricChild(5), metricChild(7), metricParent("selected")));
      writer.addDocuments(
          List.of(metricChild(1), metricChild(2), metricChild(3), metricParent("other")));
      try (DirectoryReader reader = DirectoryReader.open(writer)) {
        Sort sort = createScopedSort(scopedMapping(), true, reader, metrics);
        var hits =
            new IndexSearcher(reader).search(new TermQuery(new Term("parent", parent)), 10, sort);
        return new ParentQueryMetrics(
            hits.totalHits.value(),
            metrics.getScopedSortMatchingChildrenPerSegment().count(),
            metrics.getScopedSortMatchingChildrenPerSegment().totalAmount());
      }
    }
  }

  private static Document metricParent(String parent) {
    Document document = new Document();
    document.add(
        new StringField(
            FieldName.MetaField.EMBEDDED_ROOT.getLuceneFieldName(), "T", Field.Store.NO));
    document.add(new StringField("parent", parent, Field.Store.NO));
    return document;
  }

  private static Document metricChild(long price) {
    Document document = new Document();
    document.add(
        new StringField(
            FieldName.MetaField.EMBEDDED_PATH.getLuceneFieldName(), "variants", Field.Store.NO));
    document.add(
        new StringField(
            FieldName.MetaField.FIELD_NAMES.getLuceneFieldName(),
            "variants.inStock",
            Field.Store.NO));
    document.add(
        new SortedNumericDocValuesField(
            FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(
                FieldPath.parse("variants.price"), Optional.of(FieldPath.parse("variants"))),
            price));
    return document;
  }

  @Test
  public void createSort_singleTypeSchemaWithForeignIndexedType_rejected() throws Exception {
    FieldPath path = FieldPath.parse("variants.price");
    FieldPath scope = FieldPath.parse("variants");
    // Normal indexing drops undeclared types. Build an inconsistent reader directly to exercise
    // the defensive check against the helper's number-only int64 schema.
    Document child = new Document();
    child.add(
        new SortedNumericDocValuesField(
            FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(path, Optional.of(scope)), 5));
    child.add(
        new SortedSetDocValuesField(
            FieldName.TypeField.TOKEN.getLuceneFieldName(path, Optional.of(scope)),
            new BytesRef("z")));
    try (Directory index = new ByteBuffersDirectory();
        IndexWriter indexWriter = new IndexWriter(index, new IndexWriterConfig())) {
      indexWriter.addDocument(child);
      try (IndexReader reader = DirectoryReader.open(indexWriter)) {
        var mapping = FieldToSortableTypesMapping.create(reader);

        var exception =
            Assert.assertThrows(InvalidQueryException.class, () -> createScopedSort(mapping, true));

        assertThat(mapping.getFieldToSortableTypes(Optional.of(scope)).get(path))
            .containsExactly(FieldName.TypeField.NUMBER_INT64_V2, FieldName.TypeField.TOKEN);
        assertThat(exception)
            .hasMessageThat()
            .contains(
                "embeddedDocument-scoped sort does not support mixed sortable types"
                    + " for field 'variants.price' under scope 'variants'");
      }
    }
  }

  @Test
  public void createSort_multipleNumericRepresentations_rejected() {
    var exception =
        Assert.assertThrows(
            InvalidQueryException.class,
            () ->
                createScopedSort(
                    scopedMapping(
                        FieldName.TypeField.NUMBER_INT64_V2, FieldName.TypeField.NUMBER_DOUBLE_V2),
                    true));

    assertThat(exception).hasMessageThat().contains("mixed sortable types");
  }

  @Test
  public void createSort_scopedNullWithUndeclaredType_stillRejected() {
    var mapping =
        scopedMapping(
            FieldName.TypeField.NUMBER_INT64_V2,
            FieldName.TypeField.NULL,
            FieldName.TypeField.TOKEN);
    var error =
        Assert.assertThrows(InvalidQueryException.class, () -> createScopedSort(mapping, true));

    assertThat(error).hasMessageThat().contains("mixed sortable types");
  }

  @Test
  public void createSort_returnScope_rejected() {
    var exception =
        Assert.assertThrows(
            InvalidQueryException.class,
            () ->
                createScopedSort(
                    scopedMapping(),
                    true,
                    Representation.INT64,
                    Optional.of(new ReturnScope(FieldPath.parse("variants"))),
                    false));

    assertThat(exception).hasMessageThat().contains("cannot be used with returnScope");
  }

  @Test
  public void createSort_searchMetaWithFlagOff_rejected() {
    var exception =
        Assert.assertThrows(
            InvalidQueryException.class,
            () ->
                createScopedSort(
                    scopedMapping(), false, Representation.INT64, Optional.empty(), true));

    assertThat(exception).hasMessageThat().contains("not currently supported");
  }

  @Test
  public void createSort_hasAncestorAtScopePath_rejected() {
    EmbeddedSortScope scope =
        new EmbeddedSortScope(
            FieldPath.parse("variants"),
            BsonDocument.parse(
                """
                {"hasAncestor": {"ancestorPath": "variants", "operator": {
                  "exists": {"path": "variants.inStock"}
                }}}
                """));

    var exception = Assert.assertThrows(InvalidQueryException.class, () -> createScopedSort(scope));

    assertThat(exception).hasMessageThat().contains("sort field 'variants.price'");
    assertThat(exception)
        .hasMessageThat()
        .contains(
            "hasAncestor.ancestorPath 'variants' must be a parent of embeddedDocument.path"
                + " 'variants'");
  }

  @Test
  public void createSort_invalidHasAncestorInsideCompound_rejected() {
    EmbeddedSortScope scope =
        new EmbeddedSortScope(
            FieldPath.parse("variants"),
            BsonDocument.parse(
                """
                {"compound": {"filter": [{"hasAncestor": {
                  "ancestorPath": "variants", "operator": {"exists": {"path": "variants.inStock"}}
                }}]}}
                """));

    var exception = Assert.assertThrows(InvalidQueryException.class, () -> createScopedSort(scope));

    assertThat(exception)
        .hasMessageThat()
        .contains("hasAncestor.ancestorPath 'variants' must be a parent");
  }

  @Test
  public void createSort_hasAncestorAboveScopePath_accepted() throws Exception {
    EmbeddedSortScope scope =
        new EmbeddedSortScope(
            FieldPath.parse("variants.children"),
            BsonDocument.parse(
                """
                {"hasAncestor": {"ancestorPath": "variants", "operator": {
                  "exists": {"path": "variants.inStock"}
                }}}
                """));

    Sort sort = createScopedSort(scope);

    assertThat(sort.getSort()[0]).isInstanceOf(EmbeddedScopedDoubleSort.class);
  }

  @Test
  public void createSort_hasRootInScope_accepted() throws Exception {
    EmbeddedSortScope scope =
        new EmbeddedSortScope(
            FieldPath.parse("variants"),
            BsonDocument.parse(
                """
                {"hasRoot": {"operator": {"exists": {"path": "variants"}}}}
                """));

    Sort sort = createScopedSort(scope);

    assertThat(sort.getSort()[0]).isInstanceOf(EmbeddedScopedLongSort.class);
  }

  private static Sort createScopedSort(FieldToSortableTypesMapping mapping, boolean scopedEnabled)
      throws Exception {
    return createScopedSort(mapping, scopedEnabled, Representation.INT64, Optional.empty(), false);
  }

  private static Sort createScopedSort(EmbeddedSortScope scope) throws Exception {
    return createScopedSort(
        scopedMapping(), true, Representation.INT64, Optional.empty(), false, scope);
  }

  private static Sort createScopedSort(
      FieldToSortableTypesMapping mapping,
      boolean scopedEnabled,
      Representation representation,
      Optional<ReturnScope> returnScope,
      boolean omitDocuments)
      throws Exception {
    return createScopedSort(
        mapping,
        scopedEnabled,
        representation,
        returnScope,
        omitDocuments,
        new EmbeddedSortScope(
            FieldPath.parse("variants"),
            new BsonDocument(
                "exists", new BsonDocument("path", new BsonString("variants.inStock")))));
  }

  /** Builds a scoped sort against a real reader, so per-segment scope work can be driven. */
  private static Sort createScopedSort(
      FieldToSortableTypesMapping mapping,
      boolean scopedEnabled,
      IndexReader reader,
      IndexMetricsUpdater.QueryingMetricsUpdater metrics)
      throws Exception {
    EmbeddedSortScope scope =
        new EmbeddedSortScope(
            FieldPath.parse("variants"),
            new BsonDocument(
                "exists", new BsonDocument("path", new BsonString("variants.inStock"))));
    return scopedSortTestFactory(Representation.INT64, metrics)
        .createSort(
            Optional.of(scopedSortSpec(scope)),
            Optional.empty(),
            mapping,
            Optional.empty(),
            DEFAULT_OPTIONS,
            Optional.empty(),
            /* sortDrivesAggregation= */ false,
            reader,
            scopedEnabled)
        .orElseThrow();
  }

  private static Sort createScopedSort(
      FieldToSortableTypesMapping mapping,
      boolean scopedEnabled,
      Representation representation,
      Optional<ReturnScope> returnScope,
      boolean omitDocuments,
      EmbeddedSortScope scope)
      throws Exception {
    LuceneSearchQueryFactoryDistributor factory = scopedSortTestFactory(representation);

    try (IndexReader reader = new MultiReader()) {
      return factory
          .createSort(
              Optional.of(scopedSortSpec(scope)),
              Optional.empty(),
              mapping,
              returnScope,
              QueryOptimizationFlagsBuilder.builder()
                  .omitSearchDocumentResults(omitDocuments)
                  .build(),
              Optional.empty(),
              /* sortDrivesAggregation= */ false,
              reader,
              scopedEnabled)
          .orElseThrow();
    }
  }

  private static SortSpec scopedSortSpec(EmbeddedSortScope scope) {
    return SortSpecBuilder.builder()
        .sortField(
            SortFieldBuilder.builder()
                .path(scope.path().newChild("price").toString())
                .sortOption(
                    new UserFieldSortOptions(
                        SortOrder.ASC,
                        SortSelector.MIN,
                        NullEmptySortPosition.LOWEST,
                        Optional.of(scope)))
                .build())
        .buildSort();
  }

  private static LuceneSearchQueryFactoryDistributor scopedSortTestFactory(
      Representation representation) {
    return scopedSortTestFactory(representation, queryMetrics());
  }

  private static LuceneSearchQueryFactoryDistributor scopedSortTestFactory(
      Representation representation, IndexMetricsUpdater.QueryingMetricsUpdater metrics) {
    SearchIndexDefinition indexDefinition =
        SearchIndexDefinitionBuilder.builder()
            .indexFeatureVersion(4)
            .indexId(new ObjectId())
            .name("default")
            .database("mock_database")
            .lastObservedCollectionName("mock_collection")
            .collectionUuid(UUID.randomUUID())
            .mappings(
                DocumentFieldDefinitionBuilder.builder()
                    .field(
                        "variants",
                        FieldDefinitionBuilder.builder()
                            .embeddedDocuments(
                                EmbeddedDocumentsFieldDefinitionBuilder.builder()
                                    .dynamic(true)
                                    .field(
                                        "description",
                                        FieldDefinitionBuilder.builder()
                                            .string(StringFieldDefinitionBuilder.builder().build())
                                            .build())
                                    .field(
                                        "children",
                                        FieldDefinitionBuilder.builder()
                                            .embeddedDocuments(
                                                EmbeddedDocumentsFieldDefinitionBuilder.builder()
                                                    .dynamic(true)
                                                    .field(
                                                        "price",
                                                        FieldDefinitionBuilder.builder()
                                                            .number(
                                                                NumericFieldDefinitionBuilder
                                                                    .builder()
                                                                    .buildNumberField())
                                                            .build())
                                                    .build())
                                            .build())
                                    .field(
                                        "price",
                                        FieldDefinitionBuilder.builder()
                                            .number(
                                                NumericFieldDefinitionBuilder.builder()
                                                    .representation(representation)
                                                    .buildNumberField())
                                            .build())
                                    .build())
                            .build())
                    .build())
            .analyzerName("lucene.english")
            .build();
    return LuceneSearchQueryFactoryDistributor.create(
        indexDefinition,
        IndexFormatVersion.CURRENT,
        AnalyzerRegistryBuilder.empty(),
        SynonymRegistryBuilder.empty(),
        metrics,
        false,
        FeatureFlags.withDefaults().enable(Feature.NEW_EMBEDDED_SEARCH_CAPABILITIES).build());
  }

  private static FieldToSortableTypesMapping scopedMapping(FieldName.TypeField... types) {
    return new FieldToSortableTypesMapping(
        ImmutableSetMultimap.of(),
        ImmutableMap.of(
            FieldPath.parse("variants"),
            Arrays.stream(types)
                .collect(
                    ImmutableSetMultimap.toImmutableSetMultimap(
                        type -> FieldPath.parse("variants.price"), type -> type))));
  }
}
