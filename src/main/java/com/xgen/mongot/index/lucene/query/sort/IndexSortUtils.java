package com.xgen.mongot.index.lucene.query.sort;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.custom.NullnessAwareIndexSortRangeQuery;
import com.xgen.mongot.index.query.sort.MongotSortField;
import com.xgen.mongot.util.FieldPath;
import io.micrometer.core.instrument.Counter;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.lucene.document.LongField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.IndexSortSortedNumericDocValuesRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.SortedSetSortField;

/** Utility class for index sort operation. */
public class IndexSortUtils {

  /**
   * Extracts the index sort metadata from the first leaf reader.
   *
   * <p>Since index sort is applied uniformly across all segments in index, checking the first leaf
   * reader is sufficient. If the first segment has no index sort, then no segment has index sort.
   *
   * @param reader the index reader
   * @return the index sort metadata
   */
  public static Optional<Sort> extractFirstIndexSort(IndexReader reader) {
    if (reader.leaves().isEmpty()) {
      return Optional.empty();
    }
    return Optional.ofNullable(reader.leaves().get(0).reader().getMetaData().sort());
  }

  /**
   * Determines if a query sort uses index sort optimization.
   *
   * <p>this method is the same as TopFieldCollector#canEarlyTerminateOnPrefix.
   */
  public static boolean usesIndexSort(
      org.apache.lucene.search.Sort querySort, org.apache.lucene.search.Sort indexSort) {
    SortField[] querySortFields = querySort.getSort();
    SortField[] indexSortFields = indexSort.getSort();

    // early termination is possible if querySortFields is a prefix of indexSortFields
    if (querySortFields.length > indexSortFields.length) {
      return false;
    }

    return Arrays.asList(querySortFields)
        .equals(Arrays.asList(indexSortFields).subList(0, querySortFields.length));
  }

  /**
   * Compares two {@link SortField} instances by their semantic properties (field name, type,
   * reverse, comparator source, missing value) without checking {@code getClass()}.
   *
   * <p>Shared by {@link MqlSortedNumericSortField} and {@link MqlSortedSetSortField} to avoid
   * duplicating the SortField-level equality logic.
   */
  static boolean sortFieldBaseEquals(SortField self, SortField other) {
    if (!Objects.equals(self.getField(), other.getField())) {
      return false;
    }
    if (self.getType() != other.getType()) {
      return false;
    }
    if (self.getReverse() != other.getReverse()) {
      return false;
    }
    if (!Objects.equals(self.getComparatorSource(), other.getComparatorSource())) {
      return false;
    }
    return Objects.equals(self.getMissingValue(), other.getMissingValue());
  }

  /**
   * Checks whether expanding the query sort with nullness fields would produce a sort that aligns
   * with the index sort. Only a native marker immediately preceding its corresponding int64 or date
   * column can be skipped. Mixed sort fields use literal paths.
   *
   * <p>Comparison uses the base field path rather than the full Lucene field name so that per-shard
   * type differences (e.g., one shard has INT64 data, another has TOKEN data) do not produce
   * inconsistent expansion decisions across shards.
   *
   * @return {@code true} if the expanded query sort would be a valid prefix of the index sort
   */
  public static boolean expandedSortAlignsWithIndexSort(
      List<MongotSortField> queryFields, Sort indexSort) {
    SortField[] allIndexFields = indexSort.getSort();
    @Var int position = 0;
    for (MongotSortField field : queryFields) {
      if (hasNullnessCompanion(allIndexFields, position, field.field())) {
        position++;
      }
      if (position == allIndexFields.length) {
        return false;
      }
      SortField physical = allIndexFields[position++];
      String indexFieldName = physical.getField();
      // Mixed sorts use literal paths, including user keys that resemble private columns.
      if (physical.getType() == SortField.Type.CUSTOM
          && !(physical instanceof SortedNumericSortField)
          && !(physical instanceof SortedSetSortField)) {
        if (!field.field().toString().equals(indexFieldName)) {
          return false;
        }
        continue;
      }
      Optional<FieldName.TypeField> indexType = FieldName.TypeField.getTypeOf(indexFieldName);
      if (indexType.isEmpty()
          || !indexType.get().stripPrefix(indexFieldName).equals(field.field().toString())) {
        return false;
      }
    }
    return true;
  }

  static boolean hasNullnessCompanion(SortField[] fields, int position, FieldPath path) {
    if (position + 1 >= fields.length
        || !(fields[position] instanceof SortedNumericSortField marker)
        || marker.getNumericType() != SortField.Type.LONG
        || !FieldName.getNullnessFieldName(path).equals(marker.getField())
        || !(fields[position + 1] instanceof SortedNumericSortField value)
        || value.getNumericType() != SortField.Type.LONG
        || marker.getSelector() != value.getSelector()
        || marker.getReverse() != value.getReverse()) {
      return false;
    }
    return FieldName.TypeField.NUMBER_INT64_V2
            .getLuceneFieldName(path, Optional.empty())
            .equals(value.getField())
        || FieldName.TypeField.DATE_V2
            .getLuceneFieldName(path, Optional.empty())
            .equals(value.getField());
  }

  /**
   * Builds a range query over a V2 numeric/date field stored as a {@code long}.
   *
   * <p>On a sorted index with the optimization enabled, the queried root path must be the primary
   * sort key. {@link NullnessAwareIndexSortRangeQuery} checks each leaf's native sort fields before
   * allowing Lucene to use its sorted range, including for fields with a nullness companion.
   * Unsorted indexes and queries with the optimization disabled use the caller's fallback.
   *
   * <p>The counter tracks eligible logical primary paths. Whether the optimization runs depends on
   * the layout and values in each leaf.
   */
  public static Query rangeQuery(
      FieldPath path,
      Optional<FieldPath> embeddedRoot,
      String field,
      long lower,
      long upper,
      Optional<com.xgen.mongot.index.query.sort.Sort> indexSort,
      boolean optimizationEnabled,
      Counter indexSortRangeQueryOptimizationAppliedCounter,
      Supplier<Query> fallbackQueryProvider) {
    if (indexSort.isPresent() && optimizationEnabled) {
      Query rangeQuery = LongField.newRangeQuery(field, lower, upper);
      if (rangeQuery instanceof IndexSortSortedNumericDocValuesRangeQuery indexSortQuery) {
        if (isPrimaryIndexSortField(indexSort.get(), path, embeddedRoot)) {
          indexSortRangeQueryOptimizationAppliedCounter.increment();
          return new NullnessAwareIndexSortRangeQuery(
              indexSortQuery, Optional.of(FieldName.getNullnessFieldName(path)));
        }
        // Keep the range explain node for an unrelated sort, with useIndexSort false.
        return new NullnessAwareIndexSortRangeQuery(indexSortQuery, Optional.empty());
      }
      return rangeQuery;
    }
    return fallbackQueryProvider.get();
  }

  /**
   * Returns whether {@code path} is the first field of {@code indexSort}'s spec, i.e. the field the
   * physical Lucene index sort is actually ordered by first (index sort fields are always
   * top-level, so any {@code embeddedRoot} disqualifies a match).
   */
  public static boolean isPrimaryIndexSortField(
      com.xgen.mongot.index.query.sort.Sort indexSort,
      FieldPath path,
      Optional<FieldPath> embeddedRoot) {
    if (embeddedRoot.isPresent() || indexSort.getSortFields().isEmpty()) {
      return false;
    }
    return indexSort.getSortFields().getFirst().field().equals(path);
  }
}
