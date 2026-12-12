package com.xgen.mongot.index.lucene.query;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.sun.management.ThreadMXBean;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.StoredSourceDefinition;
import com.xgen.mongot.index.lucene.explain.ProfilingIndexSearcher;
import com.xgen.mongot.index.lucene.explain.explainers.CollectorTimingFeatureExplainer;
import com.xgen.mongot.index.lucene.explain.explainers.MetadataFeatureExplainer;
import com.xgen.mongot.index.lucene.explain.profiler.QueryProfiler;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.custom.ComputedDisjunction;
import com.xgen.mongot.index.lucene.query.custom.WrappedQuery;
import com.xgen.mongot.index.lucene.query.sort.comparator.ScopeFilters;
import com.xgen.mongot.index.lucene.query.util.DisableBulkScorerQuery;
import com.xgen.mongot.index.lucene.query.util.WrappedToChildBlockJoinQuery;
import com.xgen.mongot.index.lucene.query.util.WrappedToParentBlockJoinQuery;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.lucene.util.LuceneDocumentIdEncoder;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.queries.function.FunctionScoreQuery;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DoubleValuesSource;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.search.join.ToParentBlockJoinQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonBoolean;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonNull;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.junit.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.MockMakers;
import org.mockito.Mockito;

public class ComputedPredicateTest {
  private static final String SOURCE = FieldName.StaticField.STORED_SOURCE.getLuceneFieldName();

  private static ComputedBinding binding(String declarations, boolean prune, boolean cache)
      throws Exception {
    var definition =
        SearchIndexDefinitionBuilder.from(SearchIndexDefinitionBuilder.VALID_INDEX)
            .storedSource(StoredSourceDefinition.createIncludeAll())
            .build();
    return new ComputedBinding(
        ComputedFields.parse(BsonDocument.parse(declarations)), definition, prune, cache);
  }

  private static Document document(String state, String source) {
    var doc = new Document();
    doc.add(new StringField("state", state, Field.Store.NO));
    var raw =
        new RawBsonDocument(BsonDocument.parse(source), new BsonDocumentCodec())
            .getByteBuffer()
            .asNIO();
    byte[] bytes = new byte[raw.remaining()];
    raw.get(bytes);
    doc.add(new StoredField(SOURCE, bytes));
    return doc;
  }

  @Test
  public void values_tokenMatchAndRepeatedNumber_preservesResultsAcrossLeavesAndRewinds()
      throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("mappings", BsonDocument.parse("{fields:{country:{type:'token'}}}"));
    definition.put("storedSource", BsonDocument.parse("{include:['units']}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var stats = new ComputedBinding.Stats();
    var fields =
        new ComputedBinding(
            ComputedFields.parse(
                BsonDocument.parse(
                    """
                    {value:{$add:['$units',{$cond:[{$eq:['$country','US']},10,0]},1]},
                     matches:{$and:[{$eq:['$country','US']},{$ne:['$country','CA']}]}}
                    """)),
            index,
            true,
            true,
            stats);
    var column =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("country"), Optional.empty());
    var us = document("lot", "{units:2}");
    us.add(new SortedSetDocValuesField(column, new BytesRef("US")));
    var ca = document("lot", "{units:2}");
    ca.add(new SortedSetDocValuesField(column, new BytesRef("CA")));

    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      writer.addDocument(ca);
      writer.addDocument(us);
      writer.addDocument(ca);
      writer.commit();
      writer.addDocument(us);
      writer.commit();
      writer.addDocument(new Document());
      try (var reader = DirectoryReader.open(writer)) {
        var first = fields.values("value", reader.leaves().getFirst());
        var second = fields.values("matches", reader.leaves().get(1));
        var empty = new CountingTokenReader(reader.leaves().getLast().reader());
        var absent = fields.values("matches", empty.getContext());

        assertThat(first.get(0)).isEqualTo(new BsonInt32(3));
        assertThat(first.get(1)).isEqualTo(new BsonInt32(13));
        assertThat(first.get(2)).isEqualTo(new BsonInt32(3));
        assertThat(first.get(1)).isEqualTo(new BsonInt32(13));
        assertThat(second.get(0).asBoolean().getValue()).isTrue();
        assertThat(absent.get(0).asBoolean().getValue()).isFalse();
        assertThat(empty.opens).isEqualTo(0);
        assertThat(empty.dictionaries).isEqualTo(0);
        assertThat(stats.reads.sum()).isEqualTo(4);
      }
    }
  }

  @Test
  public void explain_collidingDeclarationNames_reusesResolvedPredicateAcrossHits()
      throws Exception {
    var prefix = "x".repeat(4094);
    var first = prefix + "Aa";
    var second = prefix + "BB";
    var declarations =
        new BsonDocument(first, BsonDocument.parse("{$eq:['$labels','a0']}"))
            .append(second, BsonDocument.parse("{$eq:['$labels','b0']}"));
    var parsed =
        Mockito.mock(
            ComputedFields.class,
            Mockito.withSettings()
                .mockMaker(MockMakers.INLINE)
                .spiedInstance(
                    ComputedFields.parse(
                        new RawBsonDocument(declarations, new BsonDocumentCodec())))
                .defaultAnswer(Mockito.CALLS_REAL_METHODS));
    var fields = tokenFields(parsed);
    var query =
        new ComputedPredicate(fields, second, new MatchAllDocsQuery(), BsonBoolean.TRUE::equals);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(labels("a", 1));
      writer.addDocument(labels("b", 1));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var hits = searcher.search(query, 2);
        Mockito.clearInvocations(parsed);

        var match = searcher.explain(query, 1);
        var miss = searcher.explain(query, 0);

        assertThat(hits.scoreDocs).hasLength(1);
        assertThat(hits.scoreDocs[0].doc).isEqualTo(1);
        assertThat(match.isMatch()).isTrue();
        assertThat(miss.isMatch()).isFalse();
        // Reopening scorers must not consult the name-keyed declaration maps for every hit.
        Mockito.verifyNoInteractions(parsed);
      }
    }
  }

  @Test
  public void values_manyAbsentLiterals_opensOneTokenColumn() throws Exception {
    var fields = tokenBinding(tokenDisjunction("absent", 500));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(labels("present", 64));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var values = fields.values("priority", leaf.getContext());

        assertThat(values.get(0)).isEqualTo(new BsonInt32(0));
        assertThat(leaf.opens).isEqualTo(1);
        assertThat(leaf.visits).isEqualTo(0);
      }
    }
  }

  @Test
  public void values_manyPresentLiterals_scansArrayOnceAndResetsOnRewind() throws Exception {
    var fields = tokenBinding(tokenDisjunction("z", 500));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(labels("a", 10_000));
      writer.addDocument(labels("z", 500));
      writer.addDocument(new Document());
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var values = fields.values("priority", leaf.getContext());

        assertThat(values.get(0)).isEqualTo(new BsonInt32(0));
        assertThat(leaf.visits).isAtMost(10_000);
        assertThat(values.get(1)).isEqualTo(new BsonInt32(1));
        assertThat(leaf.visits).isAtMost(10_001);
        assertThat(values.get(2)).isEqualTo(new BsonInt32(0));
        assertThat(values.get(0)).isEqualTo(new BsonInt32(0));
        assertThat(values.get(1)).isEqualTo(new BsonInt32(1));
        assertThat(leaf.opens).isEqualTo(2);
        assertThat(leaf.visits).isAtMost(20_002);
      }
    }
  }

  @Test
  public void values_lateTokenReader_findsAnEarlierOrdinalThroughAReference() throws Exception {
    var fields =
        tokenFields(
            """
            {last:{$eq:['$labels','z0']}, first:{$eq:['$labels','A0']}, alias:'$first',
             unused:{$eq:['$labels','m0']}}
            """);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      var first = labels("a", 1);
      first.add(label("z0"));
      writer.addDocument(first);
      writer.addDocument(labels("m", 1));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var last = fields.values("last", leaf.getContext());

        assertThat(last.get(0).asBoolean().getValue()).isTrue();
        assertThat(leaf.lookups).isEqualTo(1);
        var alias = fields.values("alias", leaf.getContext());

        assertThat(alias.get(0).asBoolean().getValue()).isTrue();
        assertThat(alias.get(1).asBoolean().getValue()).isFalse();
        assertThat(last.get(1).asBoolean().getValue()).isFalse();
        assertThat(leaf.lookups).isEqualTo(2);
        assertThat(leaf.opens).isAtMost(2);
      }
    }
  }

  @Test
  public void values_tokenReadersHandedOffTogether_shareTheWholeScan() throws Exception {
    var fields = tokenFields("{a:{$eq:['$labels','z0']},b:{$eq:['$labels','z1']}}");
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig());
        var executor = Executors.newSingleThreadExecutor()) {
      writer.addDocument(labels("a", 512));
      writer.addDocument(labels("z", 2));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var a = fields.values("a", leaf.getContext());
        var b = fields.values("b", leaf.getContext());

        var result = executor.submit(() -> List.of(a.get(0), b.get(0), b.get(1), a.get(1))).get();

        assertThat(result)
            .containsExactly(
                BsonBoolean.FALSE, BsonBoolean.FALSE, BsonBoolean.TRUE, BsonBoolean.TRUE)
            .inOrder();
        assertThat(leaf.opens).isEqualTo(1);
        assertThat(leaf.lookups).isEqualTo(2);
        assertThat(leaf.visits).isEqualTo(514);
      }
    }
  }

  @Test
  public void values_tokenReadersOnDifferentWorkers_keepSeparatePositions() throws Exception {
    var fields = tokenBinding("{$eq:['$labels','z0']}");
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig());
        var executor = Executors.newSingleThreadExecutor()) {
      writer.addDocument(labels("a", 2));
      writer.addDocument(labels("z", 1));
      writer.addDocument(labels("b", 1));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var main = fields.values("priority", leaf.getContext());
        var other = fields.values("priority", leaf.getContext());

        assertThat(main.get(1)).isEqualTo(new BsonInt32(1));
        assertThat(executor.submit(() -> other.get(0)).get()).isEqualTo(new BsonInt32(0));
        assertThat(main.get(2)).isEqualTo(new BsonInt32(0));
        assertThat(executor.submit(() -> other.get(1)).get()).isEqualTo(new BsonInt32(1));

        assertThat(leaf.opens).isEqualTo(2);
        assertThat(leaf.lookups).isEqualTo(2);
        assertThat(leaf.visits).isEqualTo(5);
      }
    }
  }

  @Test
  public void values_deepRewinds_preserveSparseHitsWhenSwitchingTerms() throws Exception {
    var fields = tokenFields("{a:{$eq:['$labels','A']}, b:{$ne:['$labels','b']}}");
    var field =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("labels"), Optional.empty());
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int id = 0; id < 256; id++) {
        var token = id == 10 ? "a" : id == 20 ? "b" : "other";
        writer.addDocument(List.of(label(token), new StringField(field, token, Field.Store.NO)));
      }
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader(), field);
        var a = fields.values("a", leaf.getContext());
        var b = fields.values("b", leaf.getContext());

        assertThat(a.get(255)).isEqualTo(BsonBoolean.FALSE);
        assertThat(b.get(200)).isEqualTo(BsonBoolean.TRUE);
        // Both readers have passed the matching documents. Seeking to 0 overshoots to 10.
        assertThat(a.get(0)).isEqualTo(BsonBoolean.FALSE);
        assertThat(a.get(9)).isEqualTo(BsonBoolean.FALSE);
        assertThat(a.get(10)).isEqualTo(BsonBoolean.TRUE);
        assertThat(b.get(20)).isEqualTo(BsonBoolean.FALSE);
        assertThat(a.get(110)).isEqualTo(BsonBoolean.FALSE);
        assertThat(a.get(10)).isEqualTo(BsonBoolean.TRUE);
        assertThat(b.get(120)).isEqualTo(BsonBoolean.TRUE);
        assertThat(b.get(20)).isEqualTo(BsonBoolean.FALSE);

        assertThat(leaf.opens).isEqualTo(0);
        assertThat(leaf.seeks).isEqualTo(2);
        assertThat(leaf.dictionaries).isAtMost(2);
        assertThat(leaf.postings).isAtMost(6);
      }
    }
  }

  @Test
  public void tokenTerms_reboundDualScope_keysAreExactAndTermsRespectTheNormalizer()
      throws Exception {
    var fields =
        ComputedFields.parse(
            BsonDocument.parse(
                """
                {root:{$eq:['$items.country','US']},lower:{$eq:['us','$items.country']},
                 'items.child':{$ne:['US','$items.country']}}
                """));
    var key = fields.tokenMatches("root").iterator().next();
    var lower = fields.tokenMatches("lower").iterator().next();
    var copy = new ComputedFields.TokenMatch("items.country", "US");

    var first = dualScope(fields, "lowercase", "none");
    var second = dualScope(fields, "none", "lowercase");

    assertThat(first.tokenTerms("root").get(copy)).isNull();
    assertThat(first.tokenTerms("root").get(key).text()).isEqualTo("us");
    assertThat(first.tokenTerms("root").get(key))
        .isSameInstanceAs(first.tokenTerms("lower").get(lower));
    assertThat(first.tokenTerms("items.child").get(key).text()).isEqualTo("US");
    assertThat(second.tokenTerms("root").get(key).text()).isEqualTo("US");
    assertThat(second.tokenTerms("lower").get(lower).text()).isEqualTo("us");
    // Exact normalization keeps two terms, but both must address the same worker column.
    assertThat(second.tokenTerms("root").get(key).field())
        .isSameInstanceAs(second.tokenTerms("lower").get(lower).field());
    assertThat(second.tokenTerms("items.child").get(key).text()).isEqualTo("us");
    assertThat(second.tokenTerms("items.child").get(key).field())
        .isNotEqualTo(second.tokenTerms("lower").get(lower).field());
  }

  private static ComputedBinding dualScope(ComputedFields fields, String root, String child)
      throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{items:[
              {type:'document',fields:{country:{type:'token',normalizer:'%s'}}},
              {type:'embeddedDocuments',fields:{country:{type:'token',normalizer:'%s'}}}]}}
            """
                .formatted(root, child)));
    return new ComputedBinding(fields, SearchIndexDefinition.fromBson(definition), true, true);
  }

  @Test
  public void values_interruptedIndexedBatch_reusesResolvedTermsAndAcceptsLateReaders()
      throws Exception {
    var fields = tokenFields("{a:" + tokenDisjunction("z", 129) + ", b:{$eq:['$labels','late']}}");
    var field =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("labels"), Optional.empty());
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(List.of(label("late"), new StringField(field, "late", Field.Store.NO)));
      writer.addDocument(List.of(label("z128"), new StringField(field, "z128", Field.Store.NO)));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader(), field);
        var first = fields.values("a", leaf.getContext());

        try (var ignored =
            QueryCancellation.withAdditionalCheck(
                () -> {
                  if (leaf.seeks >= 64) {
                    throw new QueryCancellation.OwnerClosedException();
                  }
                })) {
          assertThrows(QueryCancellation.OwnerClosedException.class, () -> first.get(0));
        }

        assertThat(leaf.seeks).isEqualTo(64);
        assertThat(first.get(0)).isEqualTo(BsonBoolean.FALSE);
        assertThat(first.get(1)).isEqualTo(BsonBoolean.TRUE);
        assertThat(leaf.seeks).isEqualTo(129);
        assertThat(leaf.dictionaries).isEqualTo(2);
        var late = fields.values("b", leaf.getContext());
        assertThat(late.get(0)).isEqualTo(BsonBoolean.TRUE);
        assertThat(first.get(0)).isEqualTo(BsonBoolean.FALSE);
        assertThat(late.get(1)).isEqualTo(BsonBoolean.FALSE);
        assertThat(leaf.seeks).isEqualTo(130);
        assertThat(leaf.postings).isAtMost(3);
        assertThat(leaf.opens).isEqualTo(0);
      }
    }
  }

  @Test
  public void values_interruptedDictionarySetup_retriesWithoutPartialOrdinals() throws Exception {
    var fields = tokenBinding(tokenDisjunction("z", 129));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(labels("z", 129));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var values = fields.values("priority", leaf.getContext());

        try (var ignored =
            QueryCancellation.withAdditionalCheck(
                () -> {
                  if (leaf.lookups >= 64) {
                    throw new QueryCancellation.OwnerClosedException();
                  }
                })) {
          assertThrows(QueryCancellation.OwnerClosedException.class, () -> values.get(0));
        }

        assertThat(leaf.lookups).isEqualTo(64);
        assertThat(leaf.visits).isEqualTo(0);
        assertThat(values.get(0)).isEqualTo(new BsonInt32(1));
        assertThat(leaf.opens).isEqualTo(1);
        assertThat(leaf.visits).isEqualTo(1);
      }
    }
  }

  @Test
  public void values_interruptedTokenScan_keepsIndependentAccessorsAndResumes() throws Exception {
    var fields = tokenBinding("{$eq:['$labels','z0']}");
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(labels("z", 1));
      writer.addDocument(labels("a", 2049));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var first = fields.values("priority", leaf.getContext());
        var second = fields.values("priority", leaf.getContext());

        assertThat(first.get(0)).isEqualTo(new BsonInt32(1));
        try (var ignored =
            QueryCancellation.withAdditionalCheck(
                () -> {
                  throw new QueryCancellation.OwnerClosedException();
                })) {
          assertThrows(QueryCancellation.OwnerClosedException.class, () -> first.get(1));
        }
        assertThat(leaf.visits).isGreaterThan(1);
        assertThat(leaf.visits).isLessThan(2050);
        assertThat(second.get(0)).isEqualTo(new BsonInt32(1));
        assertThat(first.get(1)).isEqualTo(new BsonInt32(0));
        assertThat(leaf.opens).isEqualTo(2);
        assertThat(leaf.visits).isEqualTo(2051);
      }
    }
  }

  @Test
  public void values_outOfOrderAndRepeatedLiterals_remembersEarlierMatches() throws Exception {
    var fields =
        tokenBinding(
            """
            {$and:[{$eq:['$labels','z0']},{$ne:['$labels','m0']},
              {$eq:['A0','$labels']},{$eq:['$labels','a0']},{$eq:['$labels','z0']}]}
            """);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      var first = labels("a", 1);
      first.add(label("z0"));
      writer.addDocument(first);
      writer.addDocument(labels("m", 1));
      writer.addDocument(labels("z", 1));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var values = fields.values("priority", leaf.getContext());

        assertThat(values.get(0)).isEqualTo(new BsonInt32(1));
        assertThat(leaf.visits).isEqualTo(2);
        assertThat(values.get(1)).isEqualTo(new BsonInt32(0));
        assertThat(values.get(2)).isEqualTo(new BsonInt32(0));
        assertThat(values.get(0)).isEqualTo(new BsonInt32(1));
      }
    }
  }

  private static String tokenDisjunction(String prefix, int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> "{$eq:['$labels','" + prefix + i + "']}")
        .collect(Collectors.joining(",", "{$or:[", "]}"));
  }

  private static ComputedBinding tokenBinding(String condition) throws Exception {
    return tokenFields("{priority:{$cond:[" + condition + ",1,0]}}");
  }

  private static ComputedBinding tokenFields(String declarations) throws Exception {
    return tokenFields(ComputedFields.parse(RawBsonDocument.parse(declarations)));
  }

  private static ComputedBinding tokenFields(ComputedFields fields) throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings", BsonDocument.parse("{fields:{labels:{type:'token',normalizer:'lowercase'}}}"));
    return new ComputedBinding(fields, SearchIndexDefinition.fromBson(definition), true, true);
  }

  private static SortedSetDocValuesField label(String value) {
    var field =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("labels"), Optional.empty());
    return new SortedSetDocValuesField(field, new BytesRef(value));
  }

  private static Document labels(String prefix, int count) {
    var doc = new Document();
    IntStream.range(0, count).forEach(i -> doc.add(label(prefix + i)));
    return doc;
  }

  @Test
  public void bind_tokenConditions_rejectsShadowedPathsInSameScope() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse("{fields:{country:{type:'token'},'address.city':{type:'token'}}}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var exact = ComputedFields.parse(BsonDocument.parse("{v:{$eq:['$country','US']},country:1}"));
    var ancestor =
        ComputedFields.parse(BsonDocument.parse("{address:1,v:{$ne:['Paris','$address.city']}}"));

    assertThat(
            assertThrows(
                InvalidQueryException.class, () -> new ComputedBinding(exact, index, false, false)))
        .hasMessageThat()
        .contains("computed field country");
    assertThat(
            assertThrows(
                InvalidQueryException.class,
                () -> new ComputedBinding(ancestor, index, false, false)))
        .hasMessageThat()
        .contains("Cannot traverse computed scalar address");
  }

  @Test
  public void bind_dynamicChildToken_rejectsParentPathEvenInUnselectedBranch() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{country:{type:'token'},
                items:{type:'embeddedDocuments',dynamic:{typeSet:'labels'}}}}
            """));
    definition.put("typeSets", BsonArray.parse("[{name:'labels',types:[{type:'token'}]}]"));
    var index = SearchIndexDefinition.fromBson(definition);
    var fields =
        ComputedFields.parse(
            BsonDocument.parse("{'items.v':{$cond:[false,{$eq:['$country','US']},0]}}"));

    assertThat(
            assertThrows(
                InvalidQueryException.class,
                () -> new ComputedBinding(fields, index, false, false)))
        .hasMessageThat()
        .contains("across document scopes");
  }

  @Test
  public void bind_tokenConditions_requireTokenMappingAndSameScope() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{label:{type:'string'},offers:{type:'embeddedDocuments',
              fields:{country:{type:'token'}}}}}
            """));
    definition.put("storedSource", BsonBoolean.TRUE);
    var index = SearchIndexDefinition.fromBson(definition);
    var unmapped =
        ComputedFields.parse(BsonDocument.parse("{v:{$cond:[false,{$eq:['$label','US']},0]}}"));
    var crossScope = ComputedFields.parse(BsonDocument.parse("{v:{$eq:['$offers.country','US']}}"));

    assertThat(
            assertThrows(
                InvalidQueryException.class,
                () -> new ComputedBinding(unmapped, index, false, false)))
        .hasMessageThat()
        .contains("indexed as token");
    assertThat(
            assertThrows(
                InvalidQueryException.class,
                () -> new ComputedBinding(crossScope, index, false, false)))
        .hasMessageThat()
        .contains("across document scopes");
  }

  @Test
  public void values_warmedMemo_preservesFormulaAndOperandInError() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("open", "{units:2}"));
      writer.addDocument(document("open", "{units:[1]}"));
      try (var reader = DirectoryReader.open(writer)) {
        for (boolean memo : List.of(false, true)) {
          var fields =
              binding(
                  "{amount:{$add:['$units',1,1,1,1,1,1]},"
                      + "safe:{$cond:[false,{$add:['$units',1,1,1,1,1,1]},3]}}",
                  false,
                  memo);
          var leaf = reader.leaves().getFirst();
          var values = fields.values("amount", leaf);
          var cold =
              assertThrows(
                  ComputedFields.EvaluationException.class,
                  () -> fields.values("amount", leaf).get(1));
          assertThat(cold)
              .hasMessageThat()
              .isEqualTo(
                  "Error evaluating computed field amount: Computed fields require a scalar at"
                      + " units");
          assertThat(values.get(0).asNumber().intValue()).isEqualTo(8);
          assertThat(
                  assertThrows(ComputedFields.EvaluationException.class, () -> values.get(1))
                      .getMessage())
              .isEqualTo(cold.getMessage());
          assertThat(fields.values("safe", leaf).get(1).asNumber().intValue()).isEqualTo(3);
        }
      }
    }
  }

  @Test
  public void read_opaqueTerminal_boundsAllocationAfterFetch() throws Exception {
    var management = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    var payload = new BsonBinary(new byte[1 << 20]);
    var source =
        new RawBsonDocument(
            new BsonDocument("small", new BsonBinary(new byte[1]))
                .append("large", payload)
                .append("nested", new BsonDocument("value", payload)),
            new BsonDocumentCodec());
    for (String path : List.of("small", "large", "nested")) {
      var segments = List.of(path);
      var expectedType = source.get(path).getBsonType();
      ComputedBinding.read(source, segments);
      long before = management.getCurrentThreadAllocatedBytes();
      var value = ComputedBinding.read(source, segments);
      long allocated = management.getCurrentThreadAllocatedBytes() - before;
      assertThat(value.getBsonType()).isEqualTo(expectedType);
      assertThat(allocated).isLessThan(32_768L);
    }
  }

  @Test
  public void values_opaqueOperands_preserveNullArithmeticAndTypeErrors() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("lot", "{value:{$binary:{base64:'AQI=',subType:'00'}}}"));
      writer.addDocument(document("lot", "{value:{nested:1}}"));
      writer.addDocument(document("lot", "{value:{$undefined:true}}"));
      try (var reader = DirectoryReader.open(writer)) {
        var fields =
            binding(
                "{absorbed:{$subtract:[null,'$value']},copy:'$value',"
                    + "truth:{$cond:['$value',1,0]},equal:{$eq:['$value',1]}}",
                false,
                false);
        var leaf = reader.leaves().getFirst();
        var absorbed = fields.values("absorbed", leaf);
        var copy = fields.values("copy", leaf);
        for (int doc = 0; doc < 3; doc++) {
          int target = doc;
          assertThat(absorbed.get(target)).isEqualTo(BsonNull.VALUE);
          var error =
              assertThrows(ComputedFields.EvaluationException.class, () -> copy.get(target));
          assertThat(error)
              .hasMessageThat()
              .contains("Unsupported " + List.of("BINARY", "DOCUMENT", "UNDEFINED").get(target));
          assertThrows(
              ComputedFields.EvaluationException.class,
              () -> fields.values("truth", leaf).get(target));
          assertThrows(
              ComputedFields.EvaluationException.class,
              () -> fields.values("equal", leaf).get(target));
        }
      }
    }
  }

  @Test
  public void search_threshold_countsDuplicateClausesAndScoresOnlyConfirmedTargets()
      throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("skip", "{units:1}"));
      writer.addDocument(document("open", "{units:2}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var visits = new ArrayList<Integer>();
        var expression =
            new ComputedPredicate(
                binding("{v:'$units'}", false, false),
                "v",
                new MatchAllDocsQuery(),
                value -> {
                  visits.add(value.asNumber().intValue());
                  return true;
                });
        var boosted = new BoostQuery(expression, 2);
        var physical = new TermQuery(new Term("state", "skip"));
        var clauses = List.<Query>of(boosted, boosted, physical);
        var gate = new TermQuery(new Term("state", "open"));
        for (int threshold : List.of(1, 2, 3)) {
          visits.clear();
          var group = new ComputedDisjunction(clauses, threshold, 1f);
          var query =
              new BooleanQuery.Builder()
                  .add(gate, BooleanClause.Occur.FILTER)
                  .add(group, BooleanClause.Occur.MUST)
                  .build();
          var hits = searcher.search(query, 2).scoreDocs;
          if (threshold == 3) {
            assertThat(hits).isEmpty();
            assertThat(visits).isEmpty();
          } else {
            assertThat(hits).hasLength(1);
            assertThat(hits[0].score).isEqualTo(4f);
            assertThat(visits).containsExactly(2, 2);
          }
        }
        visits.clear();
        var group = new ComputedDisjunction(clauses, 1, 0.25f);
        var scored =
            new BooleanQuery.Builder()
                .add(gate, BooleanClause.Occur.FILTER)
                .add(group, BooleanClause.Occur.MUST)
                .build();
        var hit = searcher.search(scored, 1).scoreDocs[0];
        assertThat(hit.score).isEqualTo(2.5f);
        assertThat(searcher.explain(scored, hit.doc).getValue().floatValue()).isEqualTo(2.5f);
        assertThat(visits).doesNotContain(1);
      }
    }
  }

  @Test
  public void createWeight_thresholdUsesLeafSuppliersAndResumesConfirmation() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      writer.addDocument(document("other", "{units:1}"));
      writer.addDocument(document("first", "{units:2}"));
      writer.commit();
      writer.addDocument(document("second", "{units:3}"));
      writer.addDocument(document("first", "{units:4}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        var visits = new ArrayList<Integer>();
        var expression =
            new ComputedPredicate(
                binding("{v:'$units'}", false, false),
                "v",
                new MatchAllDocsQuery(),
                v -> visits.add(v.asNumber().intValue()));
        var first = new ConstantScoreQuery(new TermQuery(new Term("state", "first")));
        var second = new ConstantScoreQuery(new TermQuery(new Term("state", "second")));
        var clauses = List.<Query>of(first, second, expression);
        var weight =
            searcher.createWeight(
                new ComputedDisjunction(clauses, 2, 1f, true), ScoreMode.COMPLETE, 1f);
        var scorer = weight.scorer(reader.leaves().getFirst());
        var phase = scorer.twoPhaseIterator();
        assertThat(phase.approximation().nextDoc()).isEqualTo(1);
        assertThat(visits).isEmpty();
        assertThat(phase.matches()).isTrue();
        assertThat(phase.matches()).isTrue();
        assertThat(scorer.score()).isEqualTo(2f);
        assertThat(visits).containsExactly(2);

        var lastScorer = weight.scorer(reader.leaves().getLast());
        var lastPhase = lastScorer.twoPhaseIterator();
        assertThat(lastPhase.approximation().advance(0)).isEqualTo(0);
        assertThat(lastPhase.matches()).isTrue();
        assertThat(lastScorer.score()).isEqualTo(2f);
        assertThat(lastScorer.iterator().nextDoc()).isEqualTo(1);
        assertThat(lastScorer.score()).isEqualTo(2f);
        assertThat(visits).containsExactly(2, 3, 4).inOrder();

        var single = new ComputedDisjunction(List.of(second, expression), 1, 1f, true);
        var only =
            searcher
                .createWeight(single, ScoreMode.COMPLETE, 1f)
                .scorer(reader.leaves().getFirst());
        assertThat(only.iterator().advance(1)).isEqualTo(1);
        assertThat(only.score()).isEqualTo(1f);
        var impossible = new ComputedDisjunction(clauses, 3, 1f, true);
        assertThat(
                searcher
                    .createWeight(impossible, ScoreMode.COMPLETE, 1f)
                    .scorerSupplier(reader.leaves().getFirst()))
            .isNull();
      }
    }
  }

  @Test
  public void score_sparseCandidates_preservesStableOrderAndDuplicateContributions()
      throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("rare", "{units:1}"));
      writer.addDocument(document("common", "{units:2}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var fields = binding("{v:'$units'}", false, false);
        var visits = new ArrayList<String>();
        var first =
            new ComputedPredicate(fields, "v", new MatchAllDocsQuery(), v -> visits.add("first"));
        var second =
            new ComputedPredicate(fields, "v", new MatchAllDocsQuery(), v -> visits.add("second"));
        var rare = new TermQuery(new Term("state", "rare"));
        var clauses = List.<Query>of(rare, rare, first, rare, rare, second, first);
        var group = new ComputedDisjunction(clauses, 1, 0.25f);
        var scorer =
            searcher.createWeight(group, ScoreMode.COMPLETE, 1f).scorer(reader.leaves().getFirst());
        var confirmation = scorer.twoPhaseIterator();
        assertThat(confirmation.approximation().advance(1)).isEqualTo(1);
        assertThat(visits).isEmpty();
        assertThat(confirmation.matches()).isTrue();
        assertThat(visits).containsExactly("first");
        assertThat(scorer.score()).isEqualTo(1.5f);
        assertThat(scorer.score()).isEqualTo(1.5f);
        assertThat(visits).containsExactly("first", "second", "first").inOrder();
      }
    }
  }

  @Test
  public void explain_noScoreUsesOriginalOccurrencesAcrossLeavesAndBoundsDetails()
      throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      writer.addDocument(document("first", "{units:1}"));
      writer.commit();
      writer.addDocument(document("second", "{units:2}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        var visits = new ArrayList<Integer>();
        var expression =
            new ComputedPredicate(
                binding("{v:'$units'}", false, false),
                "v",
                new MatchAllDocsQuery(),
                v -> visits.add(v.asNumber().intValue()));
        var clauses = new ArrayList<Query>();
        clauses.add(new TermQuery(new Term("state", "first")));
        for (int i = 0; i < 10; i++) {
          clauses.add(expression);
        }
        var group = new ComputedDisjunction(clauses, 10, 1f, true);
        var weight = searcher.createWeight(group, ScoreMode.COMPLETE_NO_SCORES, 1f);
        for (var leaf : reader.leaves()) {
          visits.clear();
          var explanation = weight.explain(leaf, 0);
          assertThat(explanation.getValue().floatValue()).isEqualTo(0f);
          assertThat(visits).hasSize(leaf.ord == 0 ? 9 : 10);
          var details = explanation.getDetails();
          assertThat(details).hasLength(9);
          for (int i = 0; i < 8; i++) {
            assertThat(details[i].getDescription())
                .isEqualTo("confirmed should[" + (i + leaf.ord) + "]");
          }
          assertThat(details[8].getDescription()).isEqualTo("2 additional confirmed clauses");
        }
      }
    }
  }

  @Test
  public void score_changingCandidateDensityResumesInStableOrderAfterAMiss() throws Exception {
    int width = 257;
    var occupancies = List.of(width, 1, 36, 37, 128, 5, 8, 256, 32);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int positioned : occupancies) {
        var doc = document("lot", "{units:1}");
        for (int i = width - positioned; i < width; i++) {
          doc.add(new StringField("tag", Integer.toString(i), Field.Store.NO));
        }
        writer.addDocument(doc);
      }
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        var visits = new ArrayList<Integer>();
        var clauses = new ArrayList<Query>();
        var fields = binding("{v:'$units'}", false, false);
        for (int i = 0; i < width; i++) {
          int ordinal = i;
          clauses.add(
              new ComputedPredicate(
                  fields,
                  "v",
                  new TermQuery(new Term("tag", Integer.toString(i))),
                  value -> {
                    visits.add(ordinal);
                    return ordinal % 4 != 0;
                  }));
        }
        var weight =
            searcher.createWeight(new ComputedDisjunction(clauses, 1, 1f), ScoreMode.COMPLETE, 1f);
        var scorer = weight.scorer(reader.leaves().getFirst());
        var phase = scorer.twoPhaseIterator();
        for (int doc = 0; doc < occupancies.size(); doc++) {
          visits.clear();
          int start = width - occupancies.get(doc);
          assertThat(phase.approximation().advance(doc)).isEqualTo(doc);
          assertThat(visits).isEmpty();
          var expected = new ArrayList<Integer>();
          for (int i = start; i < width; i++) {
            expected.add(i);
            if (i % 4 != 0) break;
          }
          boolean hit = expected.getLast() % 4 != 0;
          assertThat(phase.matches()).isEqualTo(hit);
          assertThat(phase.matches()).isEqualTo(hit);
          assertThat(visits).containsExactlyElementsIn(expected).inOrder();
          if (hit) {
            for (int i = expected.getLast() + 1; i < width; i++) expected.add(i);
            assertThat(scorer.score())
                .isEqualTo((float) expected.stream().filter(i -> i % 4 != 0).count());
            assertThat(visits).containsExactlyElementsIn(expected).inOrder();
          }
        }
      }
    }
  }

  @Test
  public void tokenWorkers_nestedPredicates_followsAliasesAndRetainsEachBindingOnce()
      throws Exception {
    var declarations = "{v:{$eq:['$labels','a']},alias:'$v',unused:1}";
    var first = tokenFields(declarations);
    var second = tokenFields(declarations);
    var scope = new MatchAllDocsQuery();
    var plain = new ComputedPredicate(first, "unused", scope, value -> true);
    var alias = new ComputedPredicate(first, "alias", scope, value -> true);
    var other = new ComputedPredicate(second, "v", scope, value -> true);
    var parents = new QueryBitSetProducer(scope);
    var child =
        new WrappedToParentBlockJoinQuery(
            new ComputedDisjunction(List.of(alias, plain, alias), 1, 1f),
            parents,
            org.apache.lucene.search.join.ScoreMode.Max);
    var profiled =
        new WrappedQuery(
            new FunctionScoreQuery(new BoostQuery(child, 2f), DoubleValuesSource.constant(1)));
    var excluded = new WrappedToChildBlockJoinQuery(new ConstantScoreQuery(other), parents);
    var query =
        new BooleanQuery.Builder()
            .add(plain, BooleanClause.Occur.MUST)
            .add(new DisjunctionMaxQuery(List.of(scope, profiled), 0f), BooleanClause.Occur.FILTER)
            .add(excluded, BooleanClause.Occur.MUST_NOT)
            .build();

    var wrapped = ScoreDetailsWrappedQuery.wrap(new DisableBulkScorerQuery(query));

    assertThat(ScoreDetailsWrappedQuery.wrap(plain).tokenWorkers()).isEmpty();
    assertThat(wrapped.tokenWorkers())
        .containsExactly(first.currentWorker(), second.currentWorker());
  }

  @Test
  public void tokenWorkers_rewrittenConstant_skipsUnusedTokenBranch() throws Exception {
    var fields = tokenFields("{v:{$cond:[true,1,{$eq:['$labels','a']}]}}");
    var predicate = new ComputedPredicate(fields, "v", new MatchAllDocsQuery(), value -> true);
    var wrapped = ScoreDetailsWrappedQuery.wrap(predicate);
    try (var reader = new org.apache.lucene.index.MultiReader()) {
      var rewritten = (ScoreDetailsWrappedQuery) new IndexSearcher(reader).rewrite(wrapped);

      assertThat(wrapped.tokenWorkers()).hasSize(1);
      assertThat(rewritten.tokenWorkers()).isEmpty();
    }
  }

  @Test
  public void scoreDetailsOnlyConfirmEligibleDocuments() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("child", "{units:0}"));
      writer.addDocument(document("parent", "{units:0}"));
      writer.addDocument(document("excluded", "{units:[1]}"));
      writer.addDocument(document("child", "{units:3}"));
      writer.addDocument(document("parent", "{}"));
      writer.addDocument(document("child", "{units:[2]}"));
      writer.addDocument(document("parent", "{}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var fields = binding("{key:'$units'}", false, false);
        var pred =
            new ComputedPredicate(
                fields,
                "key",
                new MatchAllDocsQuery(),
                v -> v.isNumber() && v.asNumber().intValue() > 0);
        var parent = new TermQuery(new Term("state", "parent"));
        var child =
            new BooleanQuery.Builder()
                .add(new TermQuery(new Term("state", "child")), BooleanClause.Occur.FILTER)
                .add(pred, BooleanClause.Occur.MUST)
                .build();
        var join =
            new WrappedToParentBlockJoinQuery(
                child,
                new QueryBitSetProducer(parent),
                org.apache.lucene.search.join.ScoreMode.Max);
        var optional =
            new BooleanQuery.Builder()
                .add(parent, BooleanClause.Occur.MUST)
                .add(pred, BooleanClause.Occur.SHOULD)
                .build();
        assertThat(searcher.explain(ScoreDetailsWrappedQuery.wrap(optional), 1).isMatch()).isTrue();
        var expectedScores =
            Map.of(
                join,
                1f,
                new WrappedQuery(join, Optional.of(FieldPath.parse("compound.must"))),
                1f,
                new BoostQuery(join, 7f),
                7f,
                new ConstantScoreQuery(join),
                1f,
                new FunctionScoreQuery(join, DoubleValuesSource.constant(4)),
                4f);
        for (var entry : expectedScores.entrySet()) {
          var wrapped = ScoreDetailsWrappedQuery.wrap(entry.getKey());
          assertThat(searcher.explain(wrapped, 1).isMatch()).isFalse();
          var detail = searcher.explain(wrapped, 4);
          assertThat(detail.isMatch()).isTrue();
          assertThat(detail.getValue().floatValue()).isEqualTo(entry.getValue());
          assertThrows(
              ComputedFields.EvaluationException.class, () -> searcher.explain(wrapped, 6));
        }
      }
    }
  }

  @Test
  public void oneBoundaryLookupPerVisitedParentBlock() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int i = 0; i < 128; i++) writer.addDocument(document("child", "{}"));
      writer.addDocument(document("parent", "{units:1}"));
      writer.addDocument(document("child", "{}"));
      writer.addDocument(document("parent", "{units:0}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var parent = new TermQuery(new Term("state", "parent"));
        var fields = binding("{v:'$units'}", false, false);
        var pred = new ComputedPredicate(fields, "v", parent, v -> v.asInt32().getValue() > 0);
        var bits = Mockito.mock(BitSet.class);
        var lookups = new AtomicInteger();
        Mockito.when(bits.nextSetBit(ArgumentMatchers.anyInt()))
            .thenAnswer(
                call -> {
                  lookups.incrementAndGet();
                  return (int) call.getArgument(0) <= 128 ? 128 : 130;
                });
        var joined =
            ComputedParentJoin.create(
                pred,
                leaf -> bits,
                SingleQueryContext.createQueryRoot(reader).withComputed(Optional.of(fields)));
        assertThat(searcher.count(joined)).isEqualTo(128);
        assertThat(lookups.get()).isEqualTo(2);
      }
    }
  }

  @Test
  public void productiveRetiredAccessorsCannotStarveLaterBatches() throws Exception {
    var stats = new ComputedBinding.Stats();
    var fields =
        new ComputedBinding(
            ComputedFields.parse(BsonDocument.parse("{v:{$add:['$units',1,1,1,1,1,1]}}")),
            SearchIndexDefinitionBuilder.from(SearchIndexDefinitionBuilder.VALID_INDEX)
                .storedSource(StoredSourceDefinition.createIncludeAll())
                .build(),
            false,
            true,
            stats);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int i = 0; i < 1025; i++) writer.addDocument(document("open", "{units:" + i + "}"));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = reader.leaves().getFirst();
        for (int batch = 0; batch < 4; batch++) {
          var values = fields.values("v", leaf);
          for (int i = 1; i <= 1024; i++) {
            values.get(0);
            values.get(i);
          }
        }
        var values = fields.values("v", leaf);
        values.get(0);
        values.get(1024);
        values.get(0);
        long before = stats.hits.sum();
        assertThat(values.get(1024).asNumber().intValue()).isEqualTo(1030);
        assertThat(stats.hits.sum()).isGreaterThan(before);
      }
    }
  }

  @Test
  public void allPlansPreserveCandidatesErrorsAndTruthAcrossLeaves() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      // The first leaf contains no stored source column at all.
      writer.addDocument(List.of(new StringField("state", "open", Field.Store.NO)));
      writer.commit();
      writer.addDocument(document("closed", "{units:[1]}"));
      writer.addDocument(document("remove", "{units:[1]}"));
      for (int i = 0; i < 80; i++) {
        writer.addDocument(document("open", i % 2 == 0 ? "{units:2}" : "{units:0}"));
      }
      writer.deleteDocuments(new Term("state", "remove"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        for (boolean prune : List.of(false, true)) {
          for (boolean cache : List.of(false, true)) {
            var fields =
                binding("{v:{$multiply:[{$ifNull:['$units',1]},1,2,1,1,1]}}", prune, cache);
            var pred =
                new ComputedPredicate(
                    fields, "v", new MatchAllDocsQuery(), v -> v.asNumber().intValue() > 0);
            var selected =
                new BooleanQuery.Builder()
                    .add(pred, BooleanClause.Occur.MUST)
                    .add(new TermQuery(new Term("state", "open")), BooleanClause.Occur.FILTER)
                    .build();
            assertThat(searcher.count(selected)).isEqualTo(41);
            assertThat(searcher.search(selected, 1).scoreDocs[0].score).isEqualTo(1f);
            assertThrows(ComputedFields.EvaluationException.class, () -> searcher.count(pred));
            var weight = searcher.createWeight(pred, ScoreMode.COMPLETE, 1);
            assertThat(weight.scorer(reader.leaves().getLast()).twoPhaseIterator()).isNotNull();
            assertThat(weight.isCacheable(reader.leaves().getLast())).isFalse();
          }
        }
      }
    }
  }

  @Test
  public void constantRewriteRespectsScopeAndDefersReachedErrors() throws Exception {
    var fields = binding("{fixed:{$cond:[true,42,'$unused']},bad:{$divide:[2,0]}}", true, false);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("closed", "{}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var scope = new TermQuery(new Term("state", "open"));
        var keep = new ComputedPredicate(fields, "fixed", scope, v -> true);
        assertThat(searcher.count(keep)).isEqualTo(0);
        assertThat(searcher.rewrite(new ComputedPredicate(fields, "fixed", scope, v -> false)))
            .isInstanceOf(MatchNoDocsQuery.class);
        assertThat(searcher.count(new ComputedPredicate(fields, "bad", scope, v -> true)))
            .isEqualTo(0);
      }
    }
  }

  @Test
  public void childSelectorConfirmsOnlyInsideTheRequestedBlock() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("child", "{units:[1]}"));
      writer.addDocument(document("parent", "{}"));
      writer.addDocument(document("child", "{units:5}"));
      writer.addDocument(document("parent", "{}"));
      writer.addDocument(document("child", "{units:[2]}"));
      writer.addDocument(document("parent", "{}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var leaf = reader.leaves().getFirst();
        var fields = binding("{v:'$units'}", false, false);
        var pred =
            new ComputedPredicate(
                fields,
                "v",
                new TermQuery(new Term("state", "child")),
                v -> v.asNumber().intValue() > 0);
        var weight = searcher.createWeight(pred, ScoreMode.COMPLETE_NO_SCORES, 1);
        var scope =
            ScopeFilters.withinBlocks(
                new QueryBitSetProducer(new TermQuery(new Term("state", "parent"))), weight);
        var children = scope.source().open(leaf);
        assertThat(children.next(2, 3)).isEqualTo(2);
        assertThat(children.next(3, 3)).isEqualTo(DocIdSetIterator.NO_MORE_DOCS);
        assertThrows(ComputedFields.EvaluationException.class, () -> children.next(4, 5));
      }
    }
  }

  @Test
  public void scopedSort_parentPredicate_doesNotReadLaterParents() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("child", "{}"));
      writer.addDocument(document("parent", "{units:0}"));
      writer.addDocument(document("child", "{}"));
      writer.addDocument(document("parent", "{units:[2]}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var parent = new TermQuery(new Term("state", "parent"));
        var parents = new QueryBitSetProducer(parent);
        var fields = binding("{v:'$units'}", false, false);
        var filter =
            new ComputedPredicate(fields, "v", parent, value -> value.asInt32().getValue() > 0);
        var childrenQuery =
            ComputedParentJoin.create(
                filter,
                parents,
                SingleQueryContext.createQueryRoot(reader).withComputed(Optional.of(fields)));
        var weight =
            searcher.createWeight(searcher.rewrite(childrenQuery), ScoreMode.COMPLETE_NO_SCORES, 1);
        var children =
            ScopeFilters.withinBlocks(parents, weight).source().open(reader.leaves().getFirst());
        assertThat(children.next(0, 1)).isEqualTo(DocIdSetIterator.NO_MORE_DOCS);
        assertThrows(ComputedFields.EvaluationException.class, () -> children.next(2, 3));
      }
    }
  }

  @Test
  public void scoredParentJoinAlsoConfirmsOnlySelectedParentsAndPreservesBoost() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("selected", "{}"));
      writer.addDocument(document("parent", "{units:0}"));
      writer.addDocument(document("other", "{}"));
      writer.addDocument(document("parent", "{units:[2]}"));
      writer.addDocument(document("selected", "{}"));
      writer.addDocument(document("selected", "{}"));
      writer.addDocument(document("parent", "{units:3}"));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var parent = new TermQuery(new Term("state", "parent"));
        var fields = binding("{v:'$units'}", false, false);
        var pred =
            new BoostQuery(
                new ComputedPredicate(fields, "v", parent, v -> v.asNumber().intValue() > 0), 7f);
        var joined =
            ComputedParentJoin.create(
                pred,
                new QueryBitSetProducer(parent),
                SingleQueryContext.createQueryRoot(reader).withComputed(Optional.of(fields)));
        var selected =
            new BooleanQuery.Builder()
                .add(joined, BooleanClause.Occur.MUST)
                .add(new TermQuery(new Term("state", "selected")), BooleanClause.Occur.FILTER)
                .build();
        var hits = searcher.search(selected, 10).scoreDocs;
        assertThat(hits).hasLength(2);
        assertThat(hits[0].doc).isEqualTo(4);
        assertThat(hits[1].doc).isEqualTo(5);
        assertThat(hits[0].score).isEqualTo(7f);
        assertThat(hits[1].score).isEqualTo(7f);
        assertThat(searcher.explain(selected, 4).getValue().floatValue()).isEqualTo(7f);
      }
    }
  }

  @Test
  public void splitSiblingsCountAndPageUsingOnlyQualifiedChildren() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            "{dynamic:false,fields:{lots:{type:'embeddedDocuments',storedSource:true}}}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var rootTerm = HasRootQueryFactory.ROOT_DOCUMENTS_QUERY.getTerm();
    var owner = FieldPath.parse("lots");
    var childScope = (TermQuery) EmbeddedDocumentQueryFactory.parentFilter(Optional.of(owner));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      // The first parent splits the two qualifying conditions. The second matches twice.
      // Its smaller, ineligible sibling must not become its ascending sort key.
      writer.addDocuments(
          List.of(
              tagged(childScope.getTerm(), "open", 1),
              tagged(childScope.getTerm(), "closed", 12),
              tagged(rootTerm, "parent", 0)));
      writer.addDocuments(
          List.of(
              tagged(childScope.getTerm(), "open", 15),
              tagged(childScope.getTerm(), "open", 11),
              tagged(childScope.getTerm(), "closed", 1),
              tagged(rootTerm, "parent", 0)));
      writer.addDocuments(
          List.of(tagged(childScope.getTerm(), "open", 8), tagged(rootTerm, "parent", 0)));
      writer.addDocument(tagged(rootTerm, "parent", 0));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        for (boolean prune : List.of(false, true)) {
          for (boolean memoize : List.of(false, true)) {
            var fields =
                new ComputedBinding(
                    ComputedFields.parse(
                        BsonDocument.parse("{'lots.key':{$add:['$lots.units',1,1,1,1,1,1]}}")),
                    index,
                    prune,
                    memoize);
            var key = FieldPath.parse("lots.key");
            var child =
                new BooleanQuery.Builder()
                    .add(new TermQuery(new Term("state", "open")), BooleanClause.Occur.FILTER)
                    .add(
                        new ComputedPredicate(
                            fields, key.toString(), childScope, v -> v.asNumber().intValue() >= 14),
                        BooleanClause.Occur.FILTER)
                    .build();
            var parents =
                new ToParentBlockJoinQuery(
                    child,
                    HasRootQueryFactory.ROOT_BIT_SET_PRODUCER,
                    org.apache.lucene.search.join.ScoreMode.None);
            assertThat(searcher.count(parents)).isEqualTo(2);
            var sort =
                new Sort(
                    fields.scopedSort(key, UserFieldSortOptions.DEFAULT_ASC, owner, child, reader));
            var first = (FieldDoc) searcher.search(parents, 1, sort).scoreDocs[0];
            assertThat(first.doc).isEqualTo(8);
            assertThat(first.fields[0]).isEqualTo(new BsonInt64(14));
            var second = (FieldDoc) searcher.searchAfter(first, parents, 1, sort).scoreDocs[0];
            assertThat(second.doc).isEqualTo(6);
            assertThat(second.fields[0]).isEqualTo(new BsonInt64(17));
            assertThat(searcher.searchAfter(second, parents, 1, sort).scoreDocs).isEmpty();
          }
        }
      }
    }
  }

  @Test
  public void scopedSort_siblingKeysRevisitChildBlocks_boundsReaderOpens() throws Exception {
    assertScopedTokenWork(4, 1, 1);
  }

  @Test
  public void scopedSort_wideChildBlocks_boundsReaderOpens() throws Exception {
    assertScopedTokenWork(257, 1, 1);
  }

  @Test
  public void scopedSort_alternatingTermsInWideChildBlocks_boundsPostingsStarts() throws Exception {
    assertScopedTokenWork(257, 2, 1);
  }

  @Test
  public void scopedSort_alternatingTermsAcrossColumns_boundsEveryChildPass() throws Exception {
    assertScopedTokenWork(257, 2, 8);
  }

  private static void assertScopedTokenWork(int childCount, int termsPerField, int columns)
      throws Exception {
    var owner = FieldPath.parse("lots");
    var mappings = BsonDocument.parse("{fields:{lots:{type:'embeddedDocuments',fields:{}}}}");
    var mapped = mappings.getDocument("fields").getDocument("lots").getDocument("fields");
    var fields = new ArrayList<String>();
    var tests = new BsonArray();
    for (int i = 0; i < columns; i++) {
      String name = "tag" + i;
      mapped.put(name, BsonDocument.parse("{type:'token'}"));
      String path = "lots." + name;
      fields.add(
          FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse(path), Optional.of(owner)));
      tests.add(BsonDocument.parse("{$eq:['$" + path + "','ok']}"));
      if (termsPerField == 2) {
        tests.add(BsonDocument.parse("{$eq:['$" + path + "','backup']}"));
      }
    }
    var condition = tests.size() == 1 ? tests.getFirst() : new BsonDocument("$or", tests);
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("mappings", mappings);
    var roots = HasRootQueryFactory.ROOT_DOCUMENTS_QUERY;
    var children = (TermQuery) EmbeddedDocumentQueryFactory.parentFilter(Optional.of(owner));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int parent = 0; parent < 6; parent++) {
        // Parent 2 must match solely through the second term, outside the trailing 64 docs.
        boolean backup = termsPerField == 2 && parent == 2;
        int matchAt = backup ? childCount / 2 : 0;
        String matchingTag = backup ? "backup" : "ok";
        for (int child = 0; child < childCount; child++) {
          var doc = tagged(children.getTerm(), "child", child);
          for (int i = 0; i < fields.size(); i++) {
            // Mix dense runs, long gaps, and a hit only in the last column.
            String value;
            if (columns > 1 && (parent == 0 || parent == 4) && child % columns == i) {
              value = (child / columns) % 2 == 0 ? "ok" : "backup";
            } else if (i == columns - 1 && child == matchAt && parent % 2 == 0) {
              value = matchingTag;
            } else {
              value = "other";
            }
            doc.add(new SortedSetDocValuesField(fields.get(i), new BytesRef(value)));
            doc.add(new StringField(fields.get(i), value, Field.Store.NO));
          }
          writer.addDocument(doc);
        }
        writer.addDocument(tagged(roots.getTerm(), "root", parent));
      }
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader(), fields);
        var declarations = new BsonDocument();
        for (int i = 0; i < 4; i++) {
          declarations.put(
              "lots.k" + i,
              new BsonDocument(
                  "$cond", new BsonArray(List.of(condition, new BsonInt32(1), new BsonInt32(0)))));
        }
        var binding =
            new ComputedBinding(
                ComputedFields.parse(declarations),
                SearchIndexDefinition.fromBson(definition),
                true,
                true);
        var keys = new SortField[4];
        for (int i = 0; i < keys.length; i++) {
          keys[i] =
              binding.scopedSort(
                  FieldPath.parse("lots.k" + i),
                  UserFieldSortOptions.DEFAULT_DESC,
                  owner,
                  children,
                  leaf);
        }

        var hits = new IndexSearcher(leaf).search(roots, 6, new Sort(keys)).scoreDocs;

        assertThat(hits).hasLength(6);
        for (int i = 0; i < hits.length; i++) {
          var hit = (FieldDoc) hits[i];
          int parent = hit.doc / (childCount + 1);
          assertThat(parent % 2).isEqualTo(i < 3 ? 0 : 1);
          assertThat(hit.fields)
              .asList()
              .containsExactlyElementsIn(
                  Collections.nCopies(keys.length, new BsonInt64(i < 3 ? 1 : 0)));
        }
        assertThat(leaf.opens).isEqualTo(0);
        assertThat(leaf.seeks).isEqualTo(tests.size());
        assertThat(leaf.dictionaries).isAtMost(2 * columns);
        assertThat(leaf.visits).isEqualTo(0);
        // One start per target and extra pass over a parent, regardless of child count.
        assertThat(leaf.postings).isAtMost(tests.size() * 6 * (keys.length - 2));
      }
    }
  }

  @Test
  public void scopedSort_explicitNullAndMissing_preservesSelectorOrder() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse("{fields:{lots:{type:'embeddedDocuments',storedSource:true}}}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var scope = FieldPath.parse("lots");
    var child = (TermQuery) EmbeddedDocumentQueryFactory.parentFilter(Optional.of(scope));
    var roots = HasRootQueryFactory.ROOT_DOCUMENTS_QUERY;
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (String source : List.of("{}", "{units:null}")) {
        var other = document("lot", source);
        other.add(new StringField(child.getTerm().field(), child.getTerm().text(), Field.Store.NO));
        writer.addDocuments(
            List.of(
                other, tagged(child.getTerm(), "lot", 4), tagged(roots.getTerm(), "auction", 0)));
      }
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var binding =
            new ComputedBinding(
                ComputedFields.parse(BsonDocument.parse("{'lots.rank':'$lots.units'}")),
                index,
                false,
                false);
        var options = UserFieldSortOptions.DEFAULT_ASC;
        var rank = FieldPath.parse("lots.rank");
        for (var order : List.of(options, options.invert())) {
          var sort = new Sort(binding.scopedSort(rank, order, scope, child, reader));
          var hits = searcher.search(roots, 2, sort).scoreDocs;
          assertThat(hits).hasLength(2);
          assertThat(hits[0].doc).isEqualTo(order == options ? 5 : 2);
          for (var hit : hits) {
            assertThat(((FieldDoc) hit).fields[0])
                .isEqualTo(
                    hit.doc == 5
                        ? options.nullEmptySortPosition().getNullMissingSortValue()
                        : new BsonInt64(4));
          }
        }
      }
    }
  }

  private static Document tagged(Term scope, String state, int units) {
    var result = document(state, "{units:" + units + "}");
    result.add(new StringField(scope.field(), scope.text(), Field.Store.NO));
    return result;
  }

  @Test
  public void guardedSourceReadsAndDiscardedCacheBudgets() throws Exception {
    var expr =
        ComputedFields.parse(
            BsonDocument.parse(
                "{cold:{$add:['$units',1,1,1,1,1,1]},"
                    + " guarded:{$cond:[true,42,{$add:['$units',1,1,1,1,1,1]}]}}"));
    var stats = new ComputedBinding.Stats();
    var fields =
        new ComputedBinding(
            expr,
            SearchIndexDefinitionBuilder.from(SearchIndexDefinitionBuilder.VALID_INDEX)
                .storedSource(StoredSourceDefinition.createIncludeAll())
                .build(),
            false,
            true,
            stats);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int i = 0; i < 1024; i++) writer.addDocument(document("any", "{units:" + i + "}"));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = reader.leaves().getFirst();
        assertThat(fields.values("guarded", leaf).get(0)).isEqualTo(new BsonInt32(42));
        assertThat(stats.reads.sum()).isEqualTo(0);
        // Each separate accessor sees unique keys until its hit rate disables its table.
        // Together they would exhaust the shared request budget if it were never refunded.
        for (int i = 0; i < 5; i++) {
          var values = fields.values("cold", leaf);
          for (int doc = 0; doc < 1024; doc++) values.get(doc);
        }
        var values = fields.values("cold", leaf);
        values.get(0);
        values.get(1);
        values.get(0);
        values.get(1);
        assertThat(stats.hits.sum()).isEqualTo(1);
      }
    }
  }

  @Test
  public void getScoreDetails_profiledPages_preservesScoresAndOperatorPaths() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(document("lot", "{units:2}"));
      writer.addDocument(document("lot", "{units:3}"));
      try (var reader = DirectoryReader.open(writer)) {
        var profiler = new QueryProfiler();
        var searcher =
            new ProfilingIndexSearcher(
                LuceneIndexSearcher.create(
                    reader,
                    Optional::empty,
                    Optional.empty(),
                    Optional.empty(),
                    false,
                    false,
                    Optional.empty()),
                profiler,
                new CollectorTimingFeatureExplainer(),
                new MetadataFeatureExplainer());
        var path = FieldPath.parse("compound.filter");
        var predicate =
            new WrappedQuery(
                new ComputedPredicate(
                    binding("{v:'$units'}", false, false),
                    "v",
                    new MatchAllDocsQuery(),
                    v -> v.asNumber().intValue() > 0),
                Optional.of(path));
        var query =
            new BooleanQuery.Builder()
                .add(predicate, BooleanClause.Occur.FILTER)
                .add(
                    new WrappedQuery(
                        new TermQuery(new Term("state", "lot")),
                        Optional.of(FieldPath.parse("compound.must"))),
                    BooleanClause.Occur.MUST)
                .build();
        var first = searcher.search(query, 1).scoreDocs[0];
        var plan = profiler.explainInformation(Explain.Verbosity.QUERY_PLANNER).getFirst().toBson();
        assertThat(plan.toJson()).contains(path.toString());
        assertThat(plan.toJson()).contains("compound.must");
        var wrapped = ScoreDetailsWrappedQuery.wrap(query);
        assertThat(searcher.explain(wrapped, first.doc).getValue().floatValue())
            .isEqualTo(first.score);
        var second = searcher.searchAfter(first, query, 1).scoreDocs[0];
        assertThat(second.doc).isNotEqualTo(first.doc);
        assertThat(searcher.explain(wrapped, second.doc).getValue().floatValue())
            .isEqualTo(second.score);
        for (var batch : profiler.explainInformation(Explain.Verbosity.QUERY_PLANNER)) {
          assertThat(batch.toBson()).isEqualTo(plan);
        }
        var threshold = new ComputedDisjunction(List.of(query, new MatchAllDocsQuery()), 2, 1f);
        assertThat(searcher.search(threshold, 1).scoreDocs[0].score).isEqualTo(first.score + 1);
        var thresholdPlan =
            profiler
                .explainInformation(Explain.Verbosity.QUERY_PLANNER)
                .getLast()
                .toBson()
                .toJson();
        assertThat(thresholdPlan).contains(path.toString());
        assertThat(thresholdPlan).contains("minimumShouldMatch");

        var fallible =
            new ComputedPredicate(
                binding("{bad:{$divide:[1,0]}}", false, false),
                "bad",
                new MatchAllDocsQuery(),
                v -> true);
        var nested =
            new ComputedDisjunction(
                List.of(new TermQuery(new Term("state", "lot")), fallible), 1, 1f);
        var group = new ComputedDisjunction(List.of(new MatchNoDocsQuery(), nested), 1, 1f);
        var filtered =
            new BooleanQuery.Builder()
                .add(query, BooleanClause.Occur.MUST)
                .add(new WrappedQuery(group, Optional.of(path)), BooleanClause.Occur.FILTER)
                .build();
        var pageOne = searcher.search(filtered, 1).scoreDocs[0];
        var pageTwo = searcher.searchAfter(pageOne, filtered, 1).scoreDocs[0];
        assertThat(pageTwo.doc).isNotEqualTo(pageOne.doc);
        var explained = ScoreDetailsWrappedQuery.wrap(filtered);
        for (var hit : List.of(pageOne, pageTwo)) {
          var detail = searcher.explain(explained, hit.doc);
          assertThat(detail.getValue().floatValue()).isEqualTo(hit.score);
          assertThat(detail.toString()).contains("confirmed should[1]");
          assertThat(detail.toString()).doesNotContain("confirmed should[0]");
        }
      }
    }
  }

  @Test
  public void createWeight_dictionaryLimit_preservesEligibleHitsAndBoost() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      for (int count : List.of(64, 65)) {
        for (int i = 0; i < count; i++) {
          var doc = document(i % 2 == 0 ? "open" : "closed", "{_id:" + i + "}");
          doc.add(
              LuceneDocumentIdEncoder.documentIdField(
                  LuceneDocumentIdEncoder.encodeDocumentId(new BsonInt32(i))));
          writer.addDocument(doc);
        }
        writer.commit();
      }
      try (var reader = DirectoryReader.open(writer)) {
        var fields = binding("{v:'$_id'}", true, false);
        var even = new TermQuery(new Term("state", "open"));
        var predicate =
            new ComputedPredicate(fields, "v", even, v -> v.asNumber().intValue() >= 62);
        var bound = fields.resolve("v");
        assertThat(
                fields.dictionaryFilter(
                    bound, reader.leaves().getFirst(), v -> v.asNumber().intValue() >= 62))
            .isPresent();
        assertThat(
                fields.dictionaryFilter(
                    bound, reader.leaves().getLast(), v -> v.asNumber().intValue() >= 62))
            .isEmpty();
        var hits = new IndexSearcher(reader).search(new BoostQuery(predicate, 5f), 10).scoreDocs;
        assertThat(java.util.Arrays.stream(hits).map(h -> h.doc).toList())
            .containsExactly(62, 126, 128);
        for (var hit : hits) {
          assertThat(hit.score).isEqualTo(5f);
        }
      }
    }
  }

  @Test
  public void dictionaryRewriteKeepsLeafLocalIdsAndTermTypes() throws Exception {
    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      for (int id = 1; id < 7; id++) {
        var doc = document("open", "{_id:" + id + "}");
        var value = LuceneDocumentIdEncoder.encodeDocumentId(new BsonInt32(id));
        doc.add(LuceneDocumentIdEncoder.documentIdField(value));
        writer.addDocument(doc);
        if (id == 3) {
          writer.commit();
        }
      }
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        for (boolean pruning : List.of(false, true)) {
          var fields = binding("{v:{$multiply:['$_id',2]}}", pruning, false);
          var pred =
              new ComputedPredicate(
                  fields, "v", new MatchAllDocsQuery(), v -> v.asNumber().intValue() >= 10);
          var weight = searcher.createWeight(pred, ScoreMode.COMPLETE, 3);
          if (pruning) {
            assertThat(weight.scorerSupplier(reader.leaves().getFirst())).isNull();
          }
          var hits = searcher.search(new BoostQuery(pred, 3), 10).scoreDocs;
          assertThat(hits).hasLength(2);
          assertThat(hits[0].doc).isEqualTo(4);
          assertThat(hits[0].score).isEqualTo(3f);
        }
      }
    }
  }

  @Test
  public void virtualDateValuesHaveLeafLocalDocumentIdsAndLosslessMilliseconds() throws Exception {
    var reads = new AtomicInteger();
    var dates =
        ComputedBinding.dateValues(
            doc -> {
              reads.incrementAndGet();
              return doc == 3 ? new BsonDateTime(Long.MAX_VALUE) : BsonNull.VALUE;
            },
            5);
    assertThat(dates.advanceExact(1)).isFalse();
    assertThat(dates.advance(3)).isEqualTo(3);
    assertThat(dates.longValue()).isEqualTo(Long.MAX_VALUE);
    assertThat(dates.nextDoc()).isEqualTo(DocIdSetIterator.NO_MORE_DOCS);
    assertThat(reads.get()).isEqualTo(3);
  }
}
