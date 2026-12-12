package com.xgen.mongot.index.lucene.query;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.analyzer.AnalyzerRegistry;
import com.xgen.mongot.index.definition.NumericFieldOptions.Representation;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.lucene.query.util.BooleanComposer;
import com.xgen.mongot.index.lucene.util.LuceneDoubleConversionUtils;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.index.query.operators.RangeOperator;
import com.xgen.mongot.index.query.points.DoublePoint;
import com.xgen.mongot.index.query.points.LongPoint;
import com.xgen.mongot.index.query.points.NumericPoint;
import com.xgen.mongot.index.synonym.SynonymRegistry;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.testing.TestUtils;
import com.xgen.testing.mongot.index.definition.DocumentFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.FieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.NumericFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.query.operators.OperatorBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class NumericRangeQueryFactoriesTest {
  private static final String PATH_QUANTITY = "quantity";

  private static Directory directory;
  private static IndexWriter writer;

  /** set up an index. */
  @Before
  public void setUp() throws IOException {
    TemporaryFolder temporaryFolder = TestUtils.getTempFolder();
    directory = new MMapDirectory(temporaryFolder.getRoot().toPath());
    writer = new IndexWriter(directory, new IndexWriterConfig());
    writer.commit();
  }

  @After
  public void tearDown() throws IOException {
    writer.close();
    directory.close();
  }

  private static Query expectedQueryForBounds(
      String path,
      NumericPoint lower,
      boolean lowerInclusive,
      NumericPoint upper,
      boolean upperInclusive) {
    return new ConstantScoreQuery(
        new BooleanQuery.Builder()
            .add(
                expectedLongQuery(path, lower, lowerInclusive, upper, upperInclusive),
                BooleanClause.Occur.SHOULD)
            .add(
                expectedDoubleQuery(path, lower, lowerInclusive, upper, upperInclusive),
                BooleanClause.Occur.SHOULD)
            .build());
  }

  private static Query expectedLongQuery(
      String path,
      NumericPoint lower,
      boolean lowerInclusive,
      NumericPoint upper,
      boolean upperInclusive) {
    long lowerBound =
        switch (lower) {
          case DoublePoint dp -> longBoundForDouble(dp.value(), lowerInclusive, false);
          case LongPoint lp -> longBoundForLong(lp.value(), lowerInclusive, false);
        };
    long upperBound =
        switch (upper) {
          case DoublePoint dp -> longBoundForDouble(dp.value(), upperInclusive, true);
          case LongPoint lp -> longBoundForLong(lp.value(), upperInclusive, true);
        };

    if (upperBound < lowerBound) {
      return new MatchNoDocsQuery(
          String.format(
              "%s bounds are outside representable range of long",
              String.format(
                  "%s%s, %s%s",
                  lowerInclusive ? "[" : "(", lower, upper, upperInclusive ? "]" : ")")));
    }

    return createLongLuceneRangeQueries(path, lowerBound, upperBound);
  }

  private static Query expectedDoubleQuery(
      String path,
      NumericPoint lower,
      boolean lowerInclusive,
      NumericPoint upper,
      boolean upperInclusive) {
    double lowerBound =
        switch (lower) {
          case DoublePoint dp -> doubleBound(dp.value(), lowerInclusive, false);
          case LongPoint lp -> doubleBound(lp.value(), lowerInclusive, false);
        };
    double upperBound =
        switch (upper) {
          case DoublePoint dp -> doubleBound(dp.value(), upperInclusive, true);
          case LongPoint lp -> doubleBound(lp.value(), upperInclusive, true);
        };

    if (upperBound < lowerBound) {
      return new MatchNoDocsQuery(
          String.format(
              "%s bounds are outside representable range of double",
              String.format(
                  "%s%s, %s%s",
                  lowerInclusive ? "[" : "(", lower, upper, upperInclusive ? "]" : ")")));
    }

    return createDoubleLuceneRangeQueries(path, lowerBound, upperBound);
  }

  private static long longBoundForLong(long value, boolean inclusive, boolean isUpper) {
    boolean isExclusive = !inclusive;
    boolean exclusiveWouldNotPushLowerOutOfBounds = isUpper || value < Long.MAX_VALUE;
    boolean exclusiveWouldNotPushUpperOutOfBounds = !isUpper || value > Long.MIN_VALUE;

    boolean shouldModifyScore =
        isExclusive
            && exclusiveWouldNotPushLowerOutOfBounds
            && exclusiveWouldNotPushUpperOutOfBounds;
    long exclusiveDelta = isUpper ? -1 : 1;

    return value + (shouldModifyScore ? exclusiveDelta : 0);
  }

  private static long longBoundForDouble(double value, boolean inclusive, boolean isUpper) {
    if (value < Long.MIN_VALUE) {
      return Long.MIN_VALUE;
    }

    if (value > Long.MAX_VALUE) {
      return Long.MAX_VALUE;
    }

    boolean isIntegral = value % 1 == 0;
    boolean isExclusive = !inclusive;
    boolean exclusiveWouldNotPushLowerOutOfBounds = (isUpper || value < Double.MAX_VALUE);
    boolean exclusiveWouldNotPushUpperOutOfBounds = (!isUpper || value > -1.0 * Double.MAX_VALUE);

    // This could be more efficient, but is much easier to read and understand this way.
    boolean shouldModifyBound =
        isIntegral
            && isExclusive
            && exclusiveWouldNotPushLowerOutOfBounds
            && exclusiveWouldNotPushUpperOutOfBounds;
    long exclusiveIntegralDelta = isUpper ? -1 : 1;
    long delta = shouldModifyBound ? exclusiveIntegralDelta : 0;

    // the number that will be the bound if the bound is either inclusive or fractional
    // [3.9, 10.1] -> [4, 10]
    // (3.9, 10.1) -> [4, 10]
    // [4.0, 10.0] -> [4, 10]
    // (4.0, 10.0) -> [5,  9]
    long truncatedNumber =
        Double.valueOf(isUpper ? Math.floor(value) : Math.ceil(value)).longValue();
    return truncatedNumber + delta;
  }

  private static double doubleBound(long value, boolean inclusive, boolean isUpper) {
    double rounded = (double) value;
    int order = new java.math.BigDecimal(rounded).compareTo(java.math.BigDecimal.valueOf(value));
    if (isUpper && (order > 0 || (!inclusive && order == 0))) return Math.nextDown(rounded);
    if (!isUpper && (order < 0 || (!inclusive && order == 0))) return Math.nextUp(rounded);
    return rounded;
  }

  private static double doubleBound(double value, boolean inclusive, boolean isUpper) {
    if (inclusive) {
      return value;
    }
    return isUpper ? Math.nextDown(value) : Math.nextUp(value);
  }

  static class NumericTestCase {
    public final String description;
    private final String path;
    private final NumericPoint lower;
    private final NumericPoint upper;
    private final boolean lowerInclusive;
    private final boolean upperInclusive;

    NumericTestCase(
        String description,
        String path,
        NumericPoint lower,
        NumericPoint upper,
        boolean lowerInclusive,
        boolean upperInclusive) {
      this.description = description;
      this.path = path;
      this.lower = lower;
      this.upper = upper;
      this.lowerInclusive = lowerInclusive;
      this.upperInclusive = upperInclusive;
    }

    static NumericTestCase fromBounds(
        NumericPoint lower, NumericPoint upper, boolean lowerInclusive, boolean upperInclusive) {
      return new NumericTestCase(
          "fromBounds: long long: ", "somePath", lower, upper, lowerInclusive, upperInclusive);
    }

    // Creates a set of variants that include this value or a value adjacent to it in a bound.
    static Collection<NumericTestCase> variantsNear(long value) {
      List<NumericTestCase> variants = new ArrayList<>();
      variants.addAll(openAt(value - 1L));
      variants.addAll(openAt(value));
      variants.addAll(openAt(value + 1L));

      variants.addAll(
          closedAt(new LongPoint(value), new LongPoint(value - 1L), new LongPoint(value + 1L)));
      return variants;
    }

    // Creates a set of variants that include this value or a value adjacent to it in a bound.
    static Collection<NumericTestCase> variantsNear(double value) {
      List<NumericTestCase> variants = new ArrayList<>();
      variants.addAll(openAt(Math.nextDown(value)));
      variants.addAll(openAt(value));
      variants.addAll(openAt(Math.nextUp(value)));
      variants.addAll(
          closedAt(
              new DoublePoint(value),
              new DoublePoint(Math.nextDown(value)),
              new DoublePoint(Math.nextUp(value))));
      return variants;
    }

    static Collection<NumericTestCase> openAt(long value) {
      return closedAt(
          new LongPoint(value), new LongPoint(Long.MIN_VALUE), new LongPoint(Long.MAX_VALUE));
    }

    static Collection<NumericTestCase> openAt(double value) {
      return closedAt(
          new DoublePoint(value),
          new DoublePoint(-1.0 * Double.MAX_VALUE),
          new DoublePoint(Double.MAX_VALUE));
    }

    // Adds these variants:
    // [min, value], [min, value)
    // [value, max], (value, max],
    static Collection<NumericTestCase> closedAt(
        NumericPoint value, NumericPoint min, NumericPoint max) {
      List<NumericTestCase> variants = new ArrayList<>();
      variants.add(fromBounds(value, max, true, true));
      variants.add(fromBounds(value, max, false, true));
      variants.add(fromBounds(min, value, true, true));
      variants.add(fromBounds(min, value, true, false));
      return variants;
    }

    @Override
    @SuppressWarnings("ConditionalExpressionNumericPromotion")
    public String toString() {
      return String.format(
          "%s: %s%s, %s%s",
          this.description,
          this.lowerInclusive ? "[" : "(",
          switch (this.lower) {
            case DoublePoint dp -> dp.value();
            case LongPoint lp -> lp.value();
          },
          switch (this.upper) {
            case DoublePoint dp -> dp.value();
            case LongPoint lp -> lp.value();
          },
          this.upperInclusive ? "]" : ")");
    }

    void test() {
      try {
        RangeOperator definition =
            OperatorBuilder.range()
                .path(this.path)
                .numericBounds(
                    Optional.of(this.lower),
                    Optional.of(this.upper),
                    this.lowerInclusive,
                    this.upperInclusive)
                .build();

        Query expected =
            expectedQueryForBounds(
                this.path, this.lower, this.lowerInclusive, this.upper, this.upperInclusive);

        LuceneSearchQueryFactoryDistributor factory = createFactoryWithDoubleOnlyColumn(this.path);
        Query result =
            factory.createQuery(
                definition,
                DirectoryReader.open(directory),
                QueryOptimizationFlags.DEFAULT_OPTIONS);
        Assert.assertEquals("long double initiated must match:", expected, result);
      } catch (Throwable e) {
        Assert.fail(
            String.format("numeric test case failed: %s: %s", this.description, e.getMessage()));
      }
    }
  }

  @Test
  public void testZero() throws Exception {
    NumericTestCase.variantsNear(0L).forEach(NumericTestCase::test);
    NumericTestCase.variantsNear(0.0).forEach(NumericTestCase::test);
  }

  @Test
  public void testNegOne() throws Exception {
    NumericTestCase.variantsNear(-1L).forEach(NumericTestCase::test);
    NumericTestCase.variantsNear(-1.0).forEach(NumericTestCase::test);
  }

  @Test
  public void testOne() throws Exception {
    NumericTestCase.variantsNear(1L).forEach(NumericTestCase::test);
    NumericTestCase.variantsNear(1.0).forEach(NumericTestCase::test);
  }

  @Test
  public void inexactIntegerOperandsFollowEachDoubleColumnsInputMapping() throws Exception {
    // At 2^53 these integers round in opposite directions.
    long base = 1L << 53;
    String doublesOnly = "doublesOnly";
    var factory = createFactoryWithDoubleOnlyColumn(doublesOnly);
    for (long value : new long[] {base + 1, base + 3}) {
      for (String path : List.of(PATH_QUANTITY, doublesOnly)) {
        var doc = new Document();
        doc.add(
            new LongField(
                "$type:double/" + path,
                LuceneDoubleConversionUtils.toLong((double) value),
                Field.Store.NO));
        writer.addDocument(doc);
      }
    }
    try (var reader = DirectoryReader.open(writer)) {
      var searcher = new IndexSearcher(reader);
      for (long value : new long[] {base + 1, base + 3}) {
        int expectedDoc = value == base + 1 ? 0 : 2;
        Optional<NumericPoint> operand = Optional.of(new LongPoint(value));
        for (var operator :
            List.of(
                OperatorBuilder.equals().path(PATH_QUANTITY).value(value).build(),
                OperatorBuilder.in()
                    .paths(List.of(doublesOnly, PATH_QUANTITY))
                    .longs(List.of(value))
                    .build(),
                OperatorBuilder.range()
                    .path(PATH_QUANTITY)
                    .numericBounds(operand, operand, true, true)
                    .build())) {
          var query = factory.createQuery(operator, reader, QueryOptimizationFlags.DEFAULT_OPTIONS);
          var hits = searcher.search(query, 4).scoreDocs;
          assertThat(hits).hasLength(1);
          assertThat(hits[0].doc).isEqualTo(expectedDoc);
        }
        // An exclusive endpoint must remove the entire rounded equality class in either direction.
        var above =
            OperatorBuilder.range()
                .path(PATH_QUANTITY)
                .numericBounds(operand, Optional.empty(), false, false)
                .build();
        var below =
            OperatorBuilder.range()
                .path(PATH_QUANTITY)
                .numericBounds(Optional.empty(), operand, false, false)
                .build();
        var greaterHits =
            searcher.search(
                    factory.createQuery(above, reader, QueryOptimizationFlags.DEFAULT_OPTIONS), 4)
                .scoreDocs;
        var lesserHits =
            searcher.search(
                    factory.createQuery(below, reader, QueryOptimizationFlags.DEFAULT_OPTIONS), 4)
                .scoreDocs;
        assertThat(Arrays.stream(greaterHits).map(hit -> hit.doc).toList())
            .isEqualTo(value == base + 1 ? List.of(2) : List.of());
        assertThat(Arrays.stream(lesserHits).map(hit -> hit.doc).toList())
            .isEqualTo(value == base + 3 ? List.of(0) : List.of());
      }
    }
  }

  private static LuceneSearchQueryFactoryDistributor createIndexSortedFactory(String mappings)
      throws Exception {
    return createIndexSortedFactory(mappings, "quantity");
  }

  private static LuceneSearchQueryFactoryDistributor createIndexSortedFactory(
      String mappings, String sortPath) throws Exception {
    var raw = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    raw.put("mappings", BsonDocument.parse(mappings));
    raw.put("sort", new BsonDocument(sortPath, new BsonInt32(1)));
    var flags = mock(DynamicFeatureFlagRegistry.class);
    when(flags.evaluateClusterInvariant(DynamicFeatureFlags.NUMERIC_V2_SEMANTICS)).thenReturn(true);
    when(flags.evaluateClusterInvariant(
            DynamicFeatureFlags.INDEX_SORT_RANGE_QUERY_OPTIMIZATION_ENABLED))
        .thenReturn(true);
    return createFactory(SearchIndexDefinition.fromBson(raw), flags);
  }

  @Test
  public void indexSortedRange_preservesFirstScalarInExistingLookupColumn() throws Exception {
    String mappings =
        "{fields:{quantity:{type:'number',representation:'int64',indexDoubles:false},"
            + "tie:{type:'number',representation:'int64'},other:{type:'number',representation:'int64'}}}";
    // The old lookup writer kept the first scalar key. Its sort column kept both spellings.
    var document = new Document();
    document.add(new org.apache.lucene.document.LongPoint("$type:int64/quantity", 1));
    document.add(new NumericDocValuesField("$type:int64/quantity", 1));
    document.add(new LongField("$type:int64V2/quantity", 1, Field.Store.NO));
    document.add(new LongField("$type:int64V2/quantity", 10, Field.Store.NO));
    document.add(new LongField("$type:int64V2/tie", 1, Field.Store.NO));
    document.add(new org.apache.lucene.document.LongPoint("$type:int64/other", 1));
    document.add(new NumericDocValuesField("$type:int64/other", 1));
    document.add(new LongField("$type:int64V2/other", 1, Field.Store.NO));
    for (String sortPath : List.of("quantity", "tie")) {
      var factory = createIndexSortedFactory(mappings, sortPath);
      var sort =
          new Sort(new SortedNumericSortField("$type:int64V2/" + sortPath, SortField.Type.LONG));
      try (var dir = new ByteBuffersDirectory();
          var sortedWriter = new IndexWriter(dir, new IndexWriterConfig().setIndexSort(sort))) {
        sortedWriter.addDocument(document);
        try (var reader = DirectoryReader.open(sortedWriter)) {
          var searcher = new IndexSearcher(reader);
          var first = OperatorBuilder.equals().path(PATH_QUANTITY).value(1).build();
          var skipped = OperatorBuilder.equals().path(PATH_QUANTITY).value(10).build();
          var unrelated = OperatorBuilder.equals().path("other").value(1).build();
          var options = QueryOptimizationFlags.DEFAULT_OPTIONS;
          assertThat(searcher.search(factory.createQuery(first, reader, options), 1).scoreDocs)
              .hasLength(1);
          assertThat(searcher.search(factory.createQuery(skipped, reader, options), 1).scoreDocs)
              .isEmpty();
          assertThat(factory.createQuery(unrelated, reader, options).toString())
              .doesNotContain("$type:int64V2/other");
        }
      }
    }
  }

  @Test
  public void indexSortedV2Int64CanUseEquivalentKeys() throws Exception {
    // Both encodings hold one scalar key per document, so the sorted column is eligible.
    String field = "$type:int64V2/quantity";
    var sort = new Sort(new SortedNumericSortField(field, SortField.Type.LONG));
    try (var dir = new ByteBuffersDirectory();
        var sortedWriter = new IndexWriter(dir, new IndexWriterConfig().setIndexSort(sort))) {
      for (long value : List.of(0L, 1L)) {
        var doc = new Document();
        doc.add(new org.apache.lucene.document.LongPoint("$type:int64/quantity", value));
        doc.add(new NumericDocValuesField("$type:int64/quantity", value));
        doc.add(new LongField(field, value, Field.Store.NO));
        sortedWriter.addDocument(doc);
      }
      try (var reader = DirectoryReader.open(sortedWriter)) {
        var searcher = new IndexSearcher(reader);
        for (boolean acceptsDoubles : List.of(false, true)) {
          var factory =
              createIndexSortedFactory(
                  "{fields:{quantity:{type:'number',representation:'int64',indexDoubles:%s}}}"
                      .formatted(acceptsDoubles));
          // An integer-only mapping can use the sort column even for a zero lookup.
          // A mapping that accepts doubles can use it when the bounds exclude both NaN keys.
          int value = acceptsDoubles ? 1 : 0;
          var equals = OperatorBuilder.equals().path(PATH_QUANTITY).value(value).build();
          var query = factory.createQuery(equals, reader, QueryOptimizationFlags.DEFAULT_OPTIONS);
          assertThat(query.toString()).contains(field);
          assertThat(searcher.count(query)).isEqualTo(1);
          assertThat(searcher.search(query, 1).scoreDocs[0].doc).isEqualTo(value);
        }
      }
    }
  }

  @Test
  public void indexSortedV2DoubleColumnMatchesRoundedInteger() throws Exception {
    var factory = createIndexSortedFactory("{fields:{quantity:{type:'number'}}}");
    // -(2^53 + 1) rounds up in both encodings.
    long operand = -(1L << 53) - 1;
    String field = "$type:doubleV2/quantity";
    var indexSort = new Sort(new SortedNumericSortField(field, SortField.Type.LONG));
    try (var dir = new ByteBuffersDirectory();
        var sortedWriter = new IndexWriter(dir, new IndexWriterConfig().setIndexSort(indexSort))) {
      for (long value : new long[] {operand + 3, operand}) {
        var doc = new Document();
        long lookup = LuceneDoubleConversionUtils.toIndexedLong(value);
        doc.add(new org.apache.lucene.document.LongPoint("$type:double/quantity", lookup));
        doc.add(new NumericDocValuesField("$type:double/quantity", lookup));
        doc.add(
            new LongField(
                field, LuceneDoubleConversionUtils.toMqlIndexedLong(value), Field.Store.NO));
        sortedWriter.addDocument(doc);
      }
      var nanDoc = new Document();
      nanDoc.add(
          new org.apache.lucene.document.LongPoint(
              "$type:double/quantity", LuceneDoubleConversionUtils.toLong(Double.NaN)));
      nanDoc.add(
          new NumericDocValuesField(
              "$type:double/quantity", LuceneDoubleConversionUtils.toLong(Double.NaN)));
      nanDoc.add(
          new LongField(
              field, LuceneDoubleConversionUtils.toMqlSortableLong(Double.NaN), Field.Store.NO));
      sortedWriter.addDocument(nanDoc);
      Optional<NumericPoint> nan = Optional.of(new DoublePoint(Double.NaN));
      var atMostNan =
          OperatorBuilder.range()
              .path(PATH_QUANTITY)
              .numericBounds(Optional.empty(), nan, false, true)
              .build();
      var equals = OperatorBuilder.equals().path(PATH_QUANTITY).value(operand).build();
      var above =
          OperatorBuilder.range()
              .path(PATH_QUANTITY)
              .numericBounds(Optional.of(new LongPoint(operand)), Optional.empty(), false, false)
              .build();
      try (var reader = DirectoryReader.open(sortedWriter)) {
        var searcher = new IndexSearcher(reader);
        for (var expected : Map.of(equals, 1, above, 2, atMostNan, 0).entrySet()) {
          var query =
              factory.createQuery(
                  expected.getKey(), reader, QueryOptimizationFlags.DEFAULT_OPTIONS);
          var hits = searcher.search(query, 2).scoreDocs;
          assertThat(hits).hasLength(1);
          assertThat(hits[0].doc).isEqualTo(expected.getValue());
        }
      }
    }
  }

  @Test
  public void mixedBoundPrecisionUsesTheStoredColumnValue() throws Exception {
    long base = 1L << 53;
    var integer = new Document();
    integer.add(new LongField("$type:int64/integers", base + 1, Field.Store.NO));
    writer.addDocument(integer);
    var floating = new Document();
    floating.add(
        new LongField(
            "$type:double/quantity",
            LuceneDoubleConversionUtils.toLong((double) base),
            Field.Store.NO));
    writer.addDocument(floating);
    try (var reader = DirectoryReader.open(writer)) {
      var searcher = new IndexSearcher(reader);
      var factory = createFactoryWithDoubleOnlyColumn(PATH_QUANTITY);
      var strict =
          OperatorBuilder.range()
              .path("integers")
              .path(PATH_QUANTITY)
              .numericBounds(
                  Optional.of(new DoublePoint(base)),
                  Optional.of(new DoublePoint(base + 2)),
                  false,
                  false)
              .build();
      var exact =
          OperatorBuilder.range()
              .path("integers")
              .path(PATH_QUANTITY)
              .numericBounds(
                  Optional.of(new LongPoint(base + 1)),
                  Optional.of(new LongPoint(base + 1)),
                  true,
                  true)
              .build();
      for (var operator : List.of(strict, exact)) {
        var query = factory.createQuery(operator, reader, QueryOptimizationFlags.DEFAULT_OPTIONS);
        assertThat(searcher.count(query)).isEqualTo(1);
        assertThat(searcher.search(query, 2).scoreDocs[0].doc).isEqualTo(0);
      }
    }
  }

  @Test
  public void testMinLong() throws Exception {
    List.of(
            NumericTestCase.fromBounds(
                new LongPoint(Long.MIN_VALUE), new LongPoint(Long.MIN_VALUE), true, true),
            NumericTestCase.fromBounds(
                new LongPoint(Long.MIN_VALUE), new LongPoint(Long.MIN_VALUE + 1), true, false),
            NumericTestCase.fromBounds(
                new DoublePoint(2.0 * Long.MIN_VALUE), new LongPoint(Long.MIN_VALUE), true, true))
        .forEach(NumericTestCase::test);
  }

  @Test
  public void testMaxLong() throws Exception {
    List.of(
            NumericTestCase.fromBounds(
                new LongPoint(Long.MAX_VALUE), new LongPoint(Long.MAX_VALUE), true, true),
            NumericTestCase.fromBounds(
                new LongPoint(Long.MAX_VALUE - 1L), new LongPoint(Long.MAX_VALUE), false, true),
            NumericTestCase.fromBounds(
                new LongPoint(Long.MAX_VALUE),
                new DoublePoint(Math.nextUp(Double.valueOf(Long.MAX_VALUE))),
                true,
                true),
            NumericTestCase.fromBounds(
                new LongPoint(Long.MAX_VALUE),
                new DoublePoint(Math.nextUp(Double.valueOf(Long.MAX_VALUE))),
                true,
                false))
        .forEach(NumericTestCase::test);
  }

  @Test
  public void testNumericRangeQueryUpperInclusive() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(Optional.empty(), Optional.of(new LongPoint(1L)), false, true)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(createLongLuceneRangeQueries("quantity", Long.MIN_VALUE, 1L), Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries("quantity", Double.NEGATIVE_INFINITY, 1.0),
                    Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range upper inclusive", expected, result);
  }

  @Test
  public void testNumericRangeQueryUpperExclusive() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(Optional.empty(), Optional.of(new LongPoint(1L)), true, false)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(createLongLuceneRangeQueries("quantity", Long.MIN_VALUE, 0L), Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", Double.NEGATIVE_INFINITY, Math.nextDown(1.0)),
                    Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range upper exclusive", expected, result);
  }

  @Test
  public void testNumericRangeQueryLowerExclusive() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(Optional.of(new LongPoint(2345L)), Optional.empty(), false, true)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(createLongLuceneRangeQueries("quantity", 2346L, Long.MAX_VALUE), Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", 2345.0 + Math.ulp(2345.0), Double.POSITIVE_INFINITY),
                    Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range lower exclusive", expected, result);
  }

  /**
   * Inclusive double bounds without fractional components should translate to correct integral and
   * floating point bounds.
   *
   * <p>{@code [2.0, 9.0]} should turn into either:
   *
   * <ul>
   *   <li>{@code [2.0, 9.0]} over doubles
   *   <li>{@code [2, 9]} over integers
   * </ul>
   */
  @Test
  public void testNumericRangeQueryDouble() throws Exception {
    String path = "quantity";
    NumericPoint lower = new DoublePoint(2.0);
    boolean lowerInclusive = true;
    NumericPoint upper = new DoublePoint(9.0);
    boolean upperInclusive = true;

    RangeOperator definition =
        OperatorBuilder.range()
            .path(path)
            .numericBounds(Optional.of(lower), Optional.of(upper), lowerInclusive, upperInclusive)
            .build();

    Query expected = expectedQueryForBounds(path, lower, lowerInclusive, upper, upperInclusive);

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range double inclusive", expected, result);
  }

  /**
   * Double bounds with fractional components should translate to correct integral and floating
   * point bounds.
   *
   * <p>{@code (3.11, 9.22)} should turn into the union of two ranges:
   *
   * <ul>
   *   <li>{@code [3.11 + e, 9.22 - e]} over doubles
   *   <li>{@code [4, 9]} over integers
   * </ul>
   */
  @Test
  public void testNumericRangeQueryDoubleBothExclusiveBothFractional() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(3.11)),
                Optional.of(new DoublePoint(9.22)),
                false,
                false)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(createLongLuceneRangeQueries("quantity", 4L, 9L), BooleanClause.Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", 3.11 + Math.ulp(3.11), 9.22 - Math.ulp(9.22)),
                    BooleanClause.Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range double fractional exclusive", expected, result);
  }

  @Test
  public void nanRangeBoundsMatchOnlyNanAtAnInclusiveEndpoint() throws Exception {
    for (double value :
        new double[] {Double.NEGATIVE_INFINITY, 0, Double.POSITIVE_INFINITY, Double.NaN}) {
      var doc = new Document();
      doc.add(
          new LongField(
              "$type:double/quantity", LuceneDoubleConversionUtils.toLong(value), Field.Store.NO));
      writer.addDocument(doc);
    }
    var zero = new Document();
    zero.add(new LongField("$type:int64/quantity", 0, Field.Store.NO));
    writer.addDocument(zero);
    assertNanRangeHits(false);

    // Independent filters can reach different elements of the same array.
    var array = new Document();
    for (double value : new double[] {Double.NaN, 0}) {
      array.add(
          new org.apache.lucene.document.LongPoint(
              "$type:doubleMultiple/quantity", LuceneDoubleConversionUtils.toLong(value)));
    }
    writer.addDocument(array);
    assertNanRangeHits(true);
  }

  private static void assertNanRangeHits(boolean withArray) throws Exception {
    Optional<NumericPoint> nan = Optional.of(new DoublePoint(Double.NaN));
    Optional<NumericPoint> one = Optional.of(new LongPoint(1));
    Optional<NumericPoint> open = Optional.empty();
    var aboveNan =
        OperatorBuilder.range().path(PATH_QUANTITY).numericBounds(nan, open, false, false).build();
    var belowNan =
        OperatorBuilder.range().path(PATH_QUANTITY).numericBounds(open, nan, false, false).build();
    var atLeastNan =
        OperatorBuilder.range().path(PATH_QUANTITY).numericBounds(nan, open, true, false).build();
    var atMostNan =
        OperatorBuilder.range().path(PATH_QUANTITY).numericBounds(open, nan, false, true).build();
    var belowOne =
        OperatorBuilder.range().path(PATH_QUANTITY).numericBounds(open, one, false, false).build();
    var mixed =
        OperatorBuilder.range().path(PATH_QUANTITY).numericBounds(nan, one, true, false).build();
    var split = OperatorBuilder.compound().filter(atLeastNan).filter(belowOne).build();
    var reversed = OperatorBuilder.compound().filter(belowOne).filter(atLeastNan).build();

    try (var reader = DirectoryReader.open(writer)) {
      var searcher = new IndexSearcher(reader);
      for (boolean fuse : List.of(false, true)) {
        var flags = mock(DynamicFeatureFlagRegistry.class);
        when(flags.evaluateClusterInvariant(DynamicFeatureFlags.QUERY_OPTIMIZER)).thenReturn(fuse);
        when(flags.evaluateClusterInvariant(DynamicFeatureFlags.RANGE_BOUNDS_MERGE_OPTIMIZATION))
            .thenReturn(fuse);
        var factory = createFactory(SearchIndexDefinitionBuilder.VALID_INDEX, flags);
        var nanHits = withArray ? List.of(3, 5) : List.of(3);
        var splitHits = withArray ? List.of(5) : List.of();
        var cases =
            Map.of(
                aboveNan,
                List.of(),
                belowNan,
                List.of(),
                atLeastNan,
                nanHits,
                atMostNan,
                nanHits,
                belowOne,
                withArray ? List.of(0, 1, 4, 5) : List.of(0, 1, 4),
                mixed,
                List.of(),
                split,
                splitHits,
                reversed,
                splitHits);
        for (var entry : cases.entrySet()) {
          var query =
              factory.createQuery(
                  entry.getKey(), reader, Optional.empty(), QueryOptimizationFlags.DEFAULT_OPTIONS);
          var hits = searcher.search(query, reader.maxDoc()).scoreDocs;
          Assert.assertEquals(
              entry.getKey().toBson().toString() + " fuse=" + fuse,
              entry.getValue(),
              Arrays.stream(hits).map(hit -> hit.doc).sorted().toList());
        }
      }
    }
  }

  @Test
  public void testNaN() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(Double.NaN)),
                Optional.of(new DoublePoint(Double.NaN)),
                true,
                true)
            .build();

    Query expected = createDoubleLuceneRangeQueries("quantity", Double.NaN, Double.NaN);

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range nan", expected, result);
  }

  @Test
  public void testNaNExclusive() {
    IllegalArgumentException e =
        Assert.assertThrows(
            IllegalArgumentException.class,
            () ->
                OperatorBuilder.range()
                    .path(PATH_QUANTITY)
                    .numericBounds(
                        Optional.of(new DoublePoint(Double.NaN)),
                        Optional.of(new DoublePoint(Double.NaN)),
                        false,
                        false)
                    .build());

    assertThat(e)
        .hasCauseThat()
        .hasMessageThat()
        .contains("bounds must both be inclusive if they are equal");
  }

  @Test
  public void testNumericRangeQueryLowerDoubleUpperNaN() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(2.0)),
                Optional.of(new DoublePoint(Double.NaN)),
                false,
                true)
            .build();

    Query expected = new MatchNoDocsQuery();

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range lower double upper nan", expected, result);
  }

  @Test
  public void testNumericRangeQueryLowerLongUpperNaN() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new LongPoint(2L)),
                Optional.of(new DoublePoint(Double.NaN)),
                false,
                true)
            .build();

    Query expected = new MatchNoDocsQuery();

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range lower long upper nan", expected, result);
  }

  @Test
  public void testNumericRangeQueryLowerNaNUpperDouble() {
    IllegalArgumentException e =
        Assert.assertThrows(
            IllegalArgumentException.class,
            () ->
                OperatorBuilder.range()
                    .path(PATH_QUANTITY)
                    .numericBounds(
                        Optional.of(new DoublePoint(Double.NaN)),
                        Optional.of(new DoublePoint(2.0)),
                        true,
                        false)
                    .build());

    assertThat(e)
        .hasCauseThat()
        .hasMessageThat()
        .contains("gt/gte must not be greater than lt/lte");
  }

  @Test
  public void testNumericRangeQueryLowerNaNUpperLong() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(Double.NaN)),
                Optional.of(new LongPoint(1L)),
                true,
                false)
            .build();

    Query expected = new MatchNoDocsQuery();

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range lower nan upper long", expected, result);
  }

  @Test
  public void testEqualExclusiveBoundsDouble() {
    IllegalArgumentException e =
        Assert.assertThrows(
            IllegalArgumentException.class,
            () ->
                OperatorBuilder.range()
                    .path(PATH_QUANTITY)
                    .numericBounds(
                        Optional.of(new DoublePoint(13.0)),
                        Optional.of(new DoublePoint(13.0)),
                        false,
                        false)
                    .build());

    assertThat(e)
        .hasCauseThat()
        .hasMessageThat()
        .contains("bounds must both be inclusive if they are equal");
  }

  @Test
  public void testEqualExclusiveBoundsLong() {
    IllegalArgumentException e =
        Assert.assertThrows(
            IllegalArgumentException.class,
            () ->
                OperatorBuilder.range()
                    .path(PATH_QUANTITY)
                    .numericBounds(
                        Optional.of(new LongPoint(13L)),
                        Optional.of(new LongPoint(13L)),
                        false,
                        false)
                    .build());

    assertThat(e)
        .hasCauseThat()
        .hasMessageThat()
        .contains("bounds must both be inclusive if they are equal");
  }

  @Test
  public void testDifferentBoundTypes() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new LongPoint(2L)), Optional.of(new DoublePoint(3.5)), false, true)
            .build();
    Query expected =
        expectedQueryForBounds(PATH_QUANTITY, new LongPoint(2L), false, new DoublePoint(3.5), true);

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range diff bound types", expected, result);
  }

  @Test
  public void testInfinity() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(Double.POSITIVE_INFINITY)),
                Optional.of(new DoublePoint(Double.POSITIVE_INFINITY)),
                true,
                true)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(
                    new MatchNoDocsQuery(
                        "[Infinity, Infinity] bounds are outside representable range of long"),
                    Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY),
                    Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range infinity", expected, result);
  }

  @Test
  public void testNegativeInfinity() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(Double.NEGATIVE_INFINITY)),
                Optional.of(new DoublePoint(Double.NEGATIVE_INFINITY)),
                true,
                true)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(
                    new MatchNoDocsQuery(
                        "[-Infinity, -Infinity] bounds are outside representable range of long"),
                    BooleanClause.Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY),
                    BooleanClause.Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range negative infinity", expected, result);
  }

  /**
   * Exclusive double bounds without fractional components should translate to correct integral and
   * floating point bounds.
   *
   * <p>{@code (2.0, 9.0)} should turn into either:
   *
   * <ul>
   *   <li>{@code [2.0 + e, 9.0 - e]} over doubles
   *   <li>{@code [3, 8]} over integers
   * </ul>
   */
  @Test
  public void testNumericRangeQueryDoubleBothExclusiveBothIntegral() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(2.0)), Optional.of(new DoublePoint(9.0)), false, false)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(createLongLuceneRangeQueries("quantity", 3L, 8L), Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", Math.nextUp(2.0), Math.nextDown(9.0)),
                    Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range double integral exclusive", expected, result);
  }

  /**
   * Inclusive double bounds with fractional components should translate to correct integral and
   * floating point bounds.
   *
   * <p>{@code [3.11, 9.22]} should turn into either:
   *
   * <ul>
   *   <li>{@code [3.11, 9.22]} over doubles
   *   <li>{@code [4, 9]} over integers
   * </ul>
   */
  @Test
  public void testNumericRangeQueryDoubleBothInclusiveBothFractional() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(3.11)), Optional.of(new DoublePoint(9.22)), true, true)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(createLongLuceneRangeQueries("quantity", 4L, 9L), Occur.SHOULD)
                .add(createDoubleLuceneRangeQueries("quantity", 3.11, 9.22), Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range double fractional inclusive", expected, result);
  }

  /**
   * Inclusive double upper bound that is less than the min representable long value should
   * translate to a MatchNoDocsQuery for $type:long.
   *
   * <p>{@code [any, -1.0*MIN_LONG - e]} should turn into either:
   *
   * <ul>
   *   <li>{@code [any, -1.0*MIN_LONG - e]} over doubles
   *   <li>{@code ∅} over integers
   * </ul>
   */
  @Test
  public void testNumericRangeQueryLessThanMinLong() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(-2.0E23)),
                Optional.of(new DoublePoint(Math.nextDown(Double.valueOf(Long.MIN_VALUE)))),
                true,
                true)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(
                    new MatchNoDocsQuery(
                        "[-2.0E23, -9.223372036854778E18] "
                            + "bounds are outside representable range of long"),
                    Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", -2.0E23, Math.nextDown(Double.valueOf(Long.MIN_VALUE))),
                    Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range long less than min inclusive", expected, result);
  }

  /**
   * Exclusive double upper bound that is less than or equal to the min representable long value
   * should translate to a MatchNoDocsQuery for $type:long.
   *
   * <p>{@code [any, -1.0*MIN_LONG)} should turn into either:
   *
   * <ul>
   *   <li>{@code [any, -1.0*MIN_LONG - e]} over doubles
   *   <li>{@code ∅} over integers
   * </ul>
   */
  @Test
  public void testNumericRangeQueryEqualExclusiveToMinLong() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(-2.0E23)),
                Optional.of(new DoublePoint(Double.valueOf(Long.MIN_VALUE))),
                true,
                false)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(
                    new MatchNoDocsQuery(
                        "[-2.0E23, -9.223372036854776E18) "
                            + "bounds are outside representable range of long"),
                    Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", -2.0E23, Math.nextDown(Double.valueOf(Long.MIN_VALUE))),
                    Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range long equal to min exclusive", expected, result);
  }

  /**
   * Inclusive double lower bound that is greater than the min representable long value should
   * translate to a MatchNoDocsQuery for $type:long.
   *
   * <p>{@code [MAX_LONG + e, any]} should turn into either:
   *
   * <ul>
   *   <li>{@code [MAX_LONG + e, any]} over doubles
   *   <li>{@code ∅} over integers
   * </ul>
   */
  @Test
  public void testNumericRangeQueryGreaterThanMaxLong() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(Math.nextUp(Double.valueOf(Long.MAX_VALUE)))),
                Optional.of(new DoublePoint(6.02E23)),
                true,
                true)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(
                    new MatchNoDocsQuery(
                        "[9.223372036854778E18, 6.02E23] bounds are "
                            + "outside representable range of long"),
                    Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", Math.nextUp(Double.valueOf(Long.MAX_VALUE)), 6.02E23),
                    Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range long greater than max inclusive", expected, result);
  }

  /**
   * Exclusive double lower bound that is greater than or equal to the min representable long value
   * should translate to a MatchNoDocsQuery for $type:long.
   *
   * <p>{@code (MAX_LONG, any)} should turn into either:
   *
   * <ul>
   *   <li>{@code [MAX_LONG + e, any]} over doubles
   *   <li>{@code ∅} over integers
   * </ul>
   */
  @Test
  public void testNumericRangeQueryEqualExclusiveToMaxLong() throws Exception {
    RangeOperator definition =
        OperatorBuilder.range()
            .path(PATH_QUANTITY)
            .numericBounds(
                Optional.of(new DoublePoint(Double.valueOf(Long.MAX_VALUE))),
                Optional.of(new DoublePoint(6.02E23)),
                false,
                true)
            .build();

    Query expected =
        new ConstantScoreQuery(
            new BooleanQuery.Builder()
                .add(
                    new MatchNoDocsQuery(
                        "(9.223372036854776E18, 6.02E23] bounds "
                            + "are outside representable range of long"),
                    Occur.SHOULD)
                .add(
                    createDoubleLuceneRangeQueries(
                        "quantity", Math.nextUp(Double.valueOf(Long.MAX_VALUE)), 6.02E23),
                    Occur.SHOULD)
                .build());

    LuceneSearchQueryFactoryDistributor factory = createFactory();
    Query result =
        factory.createQuery(
            definition, DirectoryReader.open(directory), QueryOptimizationFlags.DEFAULT_OPTIONS);
    Assert.assertEquals("numeric range long equal to max exclusive", expected, result);
  }

  static LuceneSearchQueryFactoryDistributor createFactory() {
    return createFactory(SearchIndexDefinitionBuilder.VALID_INDEX);
  }

  private static LuceneSearchQueryFactoryDistributor createFactoryWithDoubleOnlyColumn(
      String path) {
    var mappings =
        DocumentFieldDefinitionBuilder.builder()
            .dynamic(true)
            .field(
                path,
                FieldDefinitionBuilder.builder()
                    .number(
                        NumericFieldDefinitionBuilder.builder()
                            .indexIntegers(false)
                            .buildNumberField())
                    .build())
            .field(
                "integers",
                FieldDefinitionBuilder.builder()
                    .number(
                        NumericFieldDefinitionBuilder.builder()
                            .representation(Representation.INT64)
                            .indexDoubles(false)
                            .buildNumberField())
                    .build())
            .build();
    return createFactory(
        SearchIndexDefinitionBuilder.from(SearchIndexDefinitionBuilder.VALID_INDEX)
            .mappings(mappings)
            .build());
  }

  private static LuceneSearchQueryFactoryDistributor createFactory(
      SearchIndexDefinition definition) {
    return createFactory(definition, DynamicFeatureFlagRegistry.empty());
  }

  private static LuceneSearchQueryFactoryDistributor createFactory(
      SearchIndexDefinition definition, DynamicFeatureFlagRegistry flags) {
    return LuceneSearchQueryFactoryDistributor.create(
        definition,
        IndexFormatVersion.CURRENT,
        mock(AnalyzerRegistry.class),
        mock(SynonymRegistry.class),
        new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory()),
        false,
        FeatureFlags.getDefault(),
        flags);
  }

  private static Query createLongLuceneRangeQueries(
      String fieldName, long lowerBound, long upperBound) {
    return BooleanComposer.constantScoreDisjunction(
        new IndexOrDocValuesQuery(
            org.apache.lucene.document.LongPoint.newRangeQuery(
                "$type:int64/" + fieldName, lowerBound, upperBound),
            NumericDocValuesField.newSlowRangeQuery(
                "$type:int64/" + fieldName, lowerBound, upperBound)),
        org.apache.lucene.document.LongPoint.newRangeQuery(
            "$type:int64Multiple/" + fieldName, lowerBound, upperBound));
  }

  private static Query createDoubleLuceneRangeQueries(
      String fieldName, double lowerBound, double upperBound) {
    long convertedLowerBound = LuceneDoubleConversionUtils.toLong(lowerBound);
    long convertedUpperBound = LuceneDoubleConversionUtils.toLong(upperBound);
    return BooleanComposer.constantScoreDisjunction(
        new IndexOrDocValuesQuery(
            org.apache.lucene.document.LongPoint.newRangeQuery(
                "$type:double/" + fieldName, convertedLowerBound, convertedUpperBound),
            NumericDocValuesField.newSlowRangeQuery(
                "$type:double/" + fieldName, convertedLowerBound, convertedUpperBound)),
        org.apache.lucene.document.LongPoint.newRangeQuery(
            "$type:doubleMultiple/" + fieldName, convertedLowerBound, convertedUpperBound));
  }
}
