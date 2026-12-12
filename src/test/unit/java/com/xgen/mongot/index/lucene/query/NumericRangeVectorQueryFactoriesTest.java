package com.xgen.mongot.index.lucene.query;

import static com.xgen.mongot.util.bson.FloatVector.OriginalType.NATIVE;
import static org.junit.Assert.assertEquals;

import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.definition.VectorIndexDefinition;
import com.xgen.mongot.index.ingestion.BsonDocumentProcessor;
import com.xgen.mongot.index.lucene.document.DefaultIndexingPolicy;
import com.xgen.mongot.index.lucene.query.context.VectorQueryFactoryContext;
import com.xgen.mongot.index.lucene.query.custom.MongotKnnFloatQuery;
import com.xgen.mongot.index.lucene.query.util.BooleanComposer;
import com.xgen.mongot.index.lucene.util.LuceneDocumentIdEncoder;
import com.xgen.mongot.index.lucene.util.LuceneDoubleConversionUtils;
import com.xgen.mongot.index.query.MaterializedVectorSearchQuery;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.operators.VectorSearchFilter;
import com.xgen.mongot.index.query.operators.mql.MqlFilterOperator;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.Vector;
import com.xgen.testing.mongot.index.definition.VectorIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.query.ApproximateVectorQueryCriteriaBuilder;
import com.xgen.testing.mongot.index.query.VectorQueryBuilder;
import com.xgen.testing.mongot.index.query.operators.mql.ClauseBuilder;
import com.xgen.testing.mongot.index.query.operators.mql.MqlFilterOperatorBuilder;
import com.xgen.testing.mongot.index.query.operators.mql.ValueBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery.Builder;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.bson.BsonDocument;
import org.junit.Test;

public class NumericRangeVectorQueryFactoriesTest {

  private static final IndexMetricsUpdater.QueryingMetricsUpdater metrics =
      new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory());

  private static final String FILTER_PATH = "a";
  private static final String VECTOR_PATH = "vector";
  private static final VectorIndexDefinition INDEX =
      VectorIndexDefinitionBuilder.builder()
          .withEuclideanVectorField(VECTOR_PATH, 3)
          .withFilterPath(FILTER_PATH)
          .build();

  @Test
  public void testLong() throws Exception {
    List<MqlFilterOperator> operators =
        List.of(MqlFilterOperatorBuilder.lte().value(ValueBuilder.longNumber(1L)).build());

    var expected =
        new MongotKnnFloatQuery(
            metrics,
            FeatureFlags.getDefault(),
            "$type:knnVector/vector",
            new float[] {1, 2, 3},
            20,
            new Builder()
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(Long.MIN_VALUE, 1L), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(Double.NEGATIVE_INFINITY, 1.0),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .build());

    new LuceneVectorTranslation(INDEX).assertTranslatedTo(getVectorQuery(operators), expected);
  }

  @Test
  public void testInteger() throws Exception {
    List<MqlFilterOperator> operators =
        List.of(MqlFilterOperatorBuilder.gte().value(ValueBuilder.intNumber(1)).build());

    var expected =
        new MongotKnnFloatQuery(
            metrics,
            FeatureFlags.getDefault(),
            "$type:knnVector/vector",
            new float[] {1, 2, 3},
            20,
            new Builder()
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(1, Long.MAX_VALUE), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(1.0, Double.POSITIVE_INFINITY),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .build());

    new LuceneVectorTranslation(INDEX).assertTranslatedTo(getVectorQuery(operators), expected);
  }

  @Test
  public void testDouble() throws Exception {
    List<MqlFilterOperator> operators =
        List.of(
            MqlFilterOperatorBuilder.gte().value(ValueBuilder.doubleNumber(2)).build(),
            MqlFilterOperatorBuilder.lte().value(ValueBuilder.doubleNumber(9)).build());

    var expected =
        new MongotKnnFloatQuery(
            metrics,
            FeatureFlags.getDefault(),
            "$type:knnVector/vector",
            new float[] {1, 2, 3},
            20,
            new Builder()
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(2, Long.MAX_VALUE), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(2.0, Double.POSITIVE_INFINITY),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(Long.MIN_VALUE, 9), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(Double.NEGATIVE_INFINITY, 9),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .build());

    new LuceneVectorTranslation(INDEX).assertTranslatedTo(getVectorQuery(operators), expected);
  }

  @Test
  public void vectorFiltersDistinguishInt64BetweenAdjacentDoubles() throws Exception {
    var flags = FeatureFlags.getDefault();
    var context = new VectorQueryFactoryContext(INDEX, IndexFormatVersion.CURRENT, flags, metrics);
    var factory = LuceneVectorQueryFactoryDistributor.create(context);
    var policy =
        DefaultIndexingPolicy.create(
            INDEX,
            context.getIndexCapabilities(),
            new IndexMetricsUpdater.IndexingMetricsUpdater(
                SearchIndex.mockMetricsFactory(), INDEX.getType()),
            flags);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (String json :
          List.of(
              "{_id:1, vector:[1,2,3], a:9007199254740992.0}",
              "{_id:2, vector:[1,2,3], a:9007199254740993}",
              "{_id:3, vector:[1,2,3], a:9007199254740994.0}",
              "{_id:4, vector:[1,2,3], a:NaN}")) {
        var source = BsonDocument.parse(json);
        var block =
            policy.createBuilder(LuceneDocumentIdEncoder.encodeDocumentId(source.get("_id")));
        BsonDocumentProcessor.process(BsonUtils.documentToRaw(source), block);
        writer.addDocuments(block.buildBlock());
      }
      var middle = ValueBuilder.longNumber((1L << 53) + 1);
      var lower = ValueBuilder.doubleNumber(0x1.0p53);
      var nan = ValueBuilder.doubleNumber(Double.NaN);
      Map<MqlFilterOperator, Set<Integer>> cases =
          Map.of(
              MqlFilterOperatorBuilder.eq().value(middle).build(), Set.of(2),
              MqlFilterOperatorBuilder.in().values(List.of(middle)).build(), Set.of(2),
              MqlFilterOperatorBuilder.lt().value(middle).build(), Set.of(1),
              MqlFilterOperatorBuilder.gte().value(middle).build(), Set.of(2, 3),
              MqlFilterOperatorBuilder.eq().value(lower).build(), Set.of(1),
              MqlFilterOperatorBuilder.gt().value(nan).build(), Set.of(),
              MqlFilterOperatorBuilder.lt().value(nan).build(), Set.of(),
              MqlFilterOperatorBuilder.gte().value(nan).build(), Set.of(4),
              MqlFilterOperatorBuilder.lte().value(nan).build(), Set.of(4));
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var stored = reader.storedFields();
        for (var entry : cases.entrySet()) {
          var query = getVectorQuery(List.of(entry.getKey()));
          var luceneQuery =
              factory.createQuery(
                  new MaterializedVectorSearchQuery(
                      query, query.criteria().queryVector().orElseThrow()),
                  reader);
          Set<Integer> ids = new HashSet<>();
          for (var hit : searcher.search(luceneQuery, reader.maxDoc()).scoreDocs) {
            ids.add(
                LuceneDocumentIdEncoder.documentIdFromLuceneDocument(stored.document(hit.doc))
                    .asInt32()
                    .getValue());
          }
          assertEquals(entry.getKey().toString(), entry.getValue(), ids);
        }
      }
    }
  }

  private VectorSearchQuery getVectorQuery(List<MqlFilterOperator> operators) {
    return VectorQueryBuilder.builder()
        .index("test")
        .criteria(
            ApproximateVectorQueryCriteriaBuilder.builder()
                .path(FieldPath.parse("vector"))
                .numCandidates(20)
                .limit(10)
                .queryVector(Vector.fromFloats(new float[] {1f, 2f, 3f}, NATIVE))
                .filter(
                    new VectorSearchFilter.ClauseFilter(
                        ClauseBuilder.simpleClause()
                            .path(FieldPath.parse(FILTER_PATH))
                            .operators(operators)
                            .build()))
                .build())
        .build();
  }

  private static Query createLongLuceneRangeQueries(long lowerBound, long upperBound) {
    return BooleanComposer.constantScoreDisjunction(
        new IndexOrDocValuesQuery(
            org.apache.lucene.document.LongPoint.newRangeQuery(
                "$type:int64/" + FILTER_PATH, lowerBound, upperBound),
            NumericDocValuesField.newSlowRangeQuery(
                "$type:int64/" + FILTER_PATH, lowerBound, upperBound)),
        org.apache.lucene.document.LongPoint.newRangeQuery(
            "$type:int64Multiple/" + FILTER_PATH, lowerBound, upperBound));
  }

  private static Query createDoubleLuceneRangeQueries(double lowerBound, double upperBound) {
    long convertedLowerBound = LuceneDoubleConversionUtils.toLong(lowerBound);
    long convertedUpperBound = LuceneDoubleConversionUtils.toLong(upperBound);
    return BooleanComposer.constantScoreDisjunction(
        new IndexOrDocValuesQuery(
            org.apache.lucene.document.LongPoint.newRangeQuery(
                "$type:double/" + FILTER_PATH, convertedLowerBound, convertedUpperBound),
            NumericDocValuesField.newSlowRangeQuery(
                "$type:double/" + FILTER_PATH, convertedLowerBound, convertedUpperBound)),
        org.apache.lucene.document.LongPoint.newRangeQuery(
            "$type:doubleMultiple/" + FILTER_PATH, convertedLowerBound, convertedUpperBound));
  }
}
