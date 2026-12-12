package com.xgen.mongot.index.lucene.query;

import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.context.QueryFactoryContext;
import com.xgen.mongot.index.lucene.query.range.InclusiveRangeFactory;
import com.xgen.mongot.index.lucene.query.range.RangeBoundToDoubleTransformer;
import com.xgen.mongot.index.lucene.query.range.RangeBoundToLongTransformer;
import com.xgen.mongot.index.lucene.query.range.RangeQueryUtils;
import com.xgen.mongot.index.lucene.query.sort.IndexSortUtils;
import com.xgen.mongot.index.lucene.query.util.BooleanComposer;
import com.xgen.mongot.index.lucene.util.LuceneDoubleConversionUtils;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.operators.bound.NumericRangeBound;
import com.xgen.mongot.index.query.operators.bound.RangeBound;
import com.xgen.mongot.index.query.points.DoublePoint;
import com.xgen.mongot.index.query.points.LongPoint;
import com.xgen.mongot.index.query.points.NumericPoint;
import com.xgen.mongot.index.version.IndexCapabilities;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.functionalinterfaces.CheckedBiFunction;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import org.apache.commons.lang3.Range;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;

public class NumericRangeQueryFactory {

  private static final Optional<NumericPoint> NAN = Optional.of(new DoublePoint(Double.NaN));

  private static final InclusiveRangeFactory<NumericPoint, Long> LONG_INCLUSIVE_RANGE_FACTORY =
      new InclusiveRangeFactory<>(
          new LongPoint(Long.MIN_VALUE),
          new LongPoint(Long.MAX_VALUE),
          RangeBoundToLongTransformer::getLower,
          RangeBoundToLongTransformer::getUpper);

  private static final InclusiveRangeFactory<NumericPoint, Double> DOUBLE_INCLUSIVE_RANGE_FACTORY =
      new InclusiveRangeFactory<>(
          new DoublePoint(Double.NEGATIVE_INFINITY),
          new DoublePoint(Double.POSITIVE_INFINITY),
          RangeBoundToDoubleTransformer::getLower,
          RangeBoundToDoubleTransformer::getUpper);

  private final QueryFactoryContext queryFactoryContext;
  private final IndexCapabilities indexCapabilities;
  private final DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry;

  public NumericRangeQueryFactory(
      QueryFactoryContext queryFactoryContext,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry) {
    this.queryFactoryContext = queryFactoryContext;
    this.indexCapabilities = queryFactoryContext.getIndexCapabilities();
    this.dynamicFeatureFlagRegistry = dynamicFeatureFlagRegistry;
  }

  /**
   * Returns a function that produces queries based on a path option definition.
   *
   * @param bound the bounds of the range to be applied in the returned function.
   * @return a query producing function.
   */
  public CheckedBiFunction<FieldPath, Optional<FieldPath>, Query, InvalidQueryException> fromBounds(
      RangeBound<NumericPoint> bound, IndexReader reader) {
    boolean lowerNan = bound.getLower().equals(NAN);
    boolean upperNan = bound.getUpper().equals(NAN);
    if (lowerNan || upperNan) {
      // A physical range compares NaN equal only to itself. No ordered comparison to
      // another value can match it, regardless of the ordering used by either index encoding.
      if ((bound.getLower().isEmpty() || (lowerNan && bound.lowerInclusive()))
          && (bound.getUpper().isEmpty() || (upperNan && bound.upperInclusive()))) {
        return doubleQuery(bound, Optional.of(Range.of(Double.NaN, Double.NaN)), reader)::apply;
      }
      return (path, embeddedRoot) -> new MatchNoDocsQuery("NaN cannot satisfy " + bound);
    }
    var longQuery = longQuery(bound, LONG_INCLUSIVE_RANGE_FACTORY.createRange(bound), reader);
    var doubleQuery = doubleQuery(bound, DOUBLE_INCLUSIVE_RANGE_FACTORY.createRange(bound), reader);
    return (path, embeddedRoot) ->
        BooleanComposer.constantScoreDisjunction(
            longQuery.apply(path, embeddedRoot), doubleQuery.apply(path, embeddedRoot));
  }

  private static Optional<NumericPoint> roundIntegerToIndexedDouble(Optional<NumericPoint> bound) {
    // When indexing accepts integers into a double column, it rounds before comparing any bounds.
    if (bound.orElse(null) instanceof LongPoint integer
        && !integer.hasExactDoubleRepresentation()) {
      return Optional.of(new DoublePoint(integer.value()));
    }
    return bound;
  }

  private BiFunction<FieldPath, Optional<FieldPath>, Query> longQuery(
      RangeBound<NumericPoint> bounds, Optional<Range<Long>> inclusiveRange, IndexReader reader) {
    return (path, embeddedRoot) ->
        inclusiveRange
            .map(
                simpleBounds -> {
                  Supplier<Query> legacyQuery =
                      () ->
                          RangeQueryUtils.createLuceneRangeQuery(
                              FieldName.TypeField.NUMBER_INT64.getLuceneFieldName(
                                  path, embeddedRoot),
                              FieldName.TypeField.NUMBER_INT64_MULTIPLE.getLuceneFieldName(
                                  path, embeddedRoot),
                              simpleBounds.getMinimum(),
                              simpleBounds.getMaximum());

                  if (canUseIndexSort(path, embeddedRoot)) {
                    // A stored NaN has lookup key 0 and sort key Long.MIN_VALUE. The V2
                    // range is interchangeable only if it includes both keys or neither.
                    if (simpleBounds.contains(0L) != simpleBounds.contains(Long.MIN_VALUE)
                        && this.queryFactoryContext
                            .getFieldDefinitionResolver()
                            .indexesDoublesAsInt64(path, embeddedRoot)) {
                      return legacyQuery.get();
                    }
                    var v2Field =
                        FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(path, embeddedRoot);
                    return rangeQuery(
                        reader,
                        path,
                        embeddedRoot,
                        v2Field,
                        FieldName.TypeField.NUMBER_INT64,
                        FieldName.TypeField.NUMBER_INT64_MULTIPLE,
                        simpleBounds.getMinimum(),
                        simpleBounds.getMaximum(),
                        legacyQuery);
                  }
                  return legacyQuery.get();
                })
            .orElseGet(
                () ->
                    new MatchNoDocsQuery(
                        bounds + " bounds are outside representable range of long"));
  }

  private BiFunction<FieldPath, Optional<FieldPath>, Query> doubleQuery(
      RangeBound<NumericPoint> bounds, Optional<Range<Double>> exactRange, IndexReader reader) {
    var roundedLower = roundIntegerToIndexedDouble(bounds.getLower());
    var roundedUpper = roundIntegerToIndexedDouble(bounds.getUpper());
    var roundedRange =
        roundedLower.equals(bounds.getLower()) && roundedUpper.equals(bounds.getUpper())
            ? exactRange
            : DOUBLE_INCLUSIVE_RANGE_FACTORY.createRange(
                new NumericRangeBound(
                    roundedLower, roundedUpper, bounds.lowerInclusive(), bounds.upperInclusive()));
    boolean mappingAffectsRange = !roundedRange.equals(exactRange);
    return (path, embeddedRoot) -> {
      var inclusiveRange =
          mappingAffectsRange
                  && this.queryFactoryContext
                      .getFieldDefinitionResolver()
                      .roundsIntegerOperandsForDoubleColumn(path, embeddedRoot)
              ? roundedRange
              : exactRange;
      return inclusiveRange
          .map(
              simpleBounds -> {
                Supplier<Query> legacyQuery =
                    () ->
                        RangeQueryUtils.createLuceneRangeQuery(
                            FieldName.TypeField.NUMBER_DOUBLE.getLuceneFieldName(
                                path, embeddedRoot),
                            FieldName.TypeField.NUMBER_DOUBLE_MULTIPLE.getLuceneFieldName(
                                path, embeddedRoot),
                            LuceneDoubleConversionUtils.toLong(simpleBounds.getMinimum()),
                            LuceneDoubleConversionUtils.toLong(simpleBounds.getMaximum()));

                if (canUseIndexSort(path, embeddedRoot)) {
                  var v2Field =
                      FieldName.TypeField.NUMBER_DOUBLE_V2.getLuceneFieldName(path, embeddedRoot);
                  long lower =
                      LuceneDoubleConversionUtils.toMqlSortableLong(simpleBounds.getMinimum());
                  long upper =
                      LuceneDoubleConversionUtils.toMqlSortableLong(simpleBounds.getMaximum());
                  return rangeQuery(
                      reader,
                      path,
                      embeddedRoot,
                      v2Field,
                      FieldName.TypeField.NUMBER_DOUBLE,
                      FieldName.TypeField.NUMBER_DOUBLE_MULTIPLE,
                      lower,
                      upper,
                      legacyQuery);
                }
                return legacyQuery.get();
              })
          .orElseGet(
              () ->
                  new MatchNoDocsQuery(
                      bounds + " bounds are outside representable range of double"));
    };
  }

  private boolean canUseIndexSort(FieldPath path, Optional<FieldPath> embeddedRoot) {
    return this.indexCapabilities.supportsEmbeddedNumericAndDateV2()
        && this.queryFactoryContext
            .getIndexSort()
            .filter(sort -> IndexSortUtils.isPrimaryIndexSortField(sort, path, embeddedRoot))
            .isPresent()
        && this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
            DynamicFeatureFlags.NUMERIC_V2_SEMANTICS)
        && this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
            DynamicFeatureFlags.INDEX_SORT_RANGE_QUERY_OPTIMIZATION_ENABLED);
  }

  private Query rangeQuery(
      IndexReader reader,
      FieldPath path,
      Optional<FieldPath> embeddedRoot,
      String v2Field,
      FieldName.TypeField scalar,
      FieldName.TypeField multiple,
      long lower,
      long upper,
      Supplier<Query> fallbackQueryProvider) {
    boolean canUseSortedLookup =
        RangeQueryUtils.canUseSortedNumericLookup(
            reader,
            v2Field,
            scalar.getLuceneFieldName(path, embeddedRoot),
            multiple.getLuceneFieldName(path, embeddedRoot));
    return IndexSortUtils.rangeQuery(
        path,
        embeddedRoot,
        v2Field,
        lower,
        upper,
        this.queryFactoryContext.getIndexSort(),
        canUseSortedLookup,
        this.queryFactoryContext.getMetrics().getIndexSortRangeQueryOptimizationAppliedCounter(),
        fallbackQueryProvider);
  }
}
