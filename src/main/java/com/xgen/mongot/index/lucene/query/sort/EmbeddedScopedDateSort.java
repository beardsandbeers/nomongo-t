package com.xgen.mongot.index.lucene.query.sort;

import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.sort.comparator.EmbeddedScopedLongComparator;
import com.xgen.mongot.index.lucene.query.sort.comparator.MqlLongComparator;
import com.xgen.mongot.index.lucene.query.sort.comparator.ScopeFilters;
import com.xgen.mongot.index.query.sort.BucketSort;
import com.xgen.mongot.index.query.sort.MongotSortField;
import com.xgen.mongot.util.FieldPath;
import java.util.Optional;
import java.util.function.Consumer;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSelector;

/**
 * A date sort field scoped to the matching children of an {@code embeddedDocuments} block. Dates
 * are indexed as int64 millis ({@link MqlDateSort}), so this reuses the int64 block-join reduction
 * ({@link EmbeddedScopedLongComparator} over {@link
 * com.xgen.mongot.index.lucene.query.sort.comparator.BlockJoinReducedNumericDocValues}) -- MIN
 * ascending / MAX descending over a root's matching children -- with the {@code MqlDateSort}
 * wrapper decoding the reduced value back to a BSON date. The child-selecting operator is resolved
 * at the query layer (CLOUDP-441316); this engine takes the {@link ScopeFilters} directly.
 */
public class EmbeddedScopedDateSort extends MqlDateSort implements BucketSort {

  private final ScopeFilters scope;
  private final MongotSortField sortField;
  private final FieldPath embeddedPath;

  public EmbeddedScopedDateSort(
      MongotSortField sortField, FieldPath embeddedPath, ScopeFilters scope) {
    super(
        FieldName.TypeField.DATE_V2,
        sortField,
        /* enablePruning= */ false,
        Optional.of(embeddedPath),
        /* indexSorted= */ false,
        /* isIndexWriterConfigSortField= */ false);
    this.scope = scope;
    this.sortField = sortField;
    this.embeddedPath = embeddedPath;
  }

  @Override
  public SortField forBuckets(Consumer<Runnable> onLeafChange) {
    var shared = this.scope.forBuckets(onLeafChange);
    return shared == this.scope
        ? this
        : new EmbeddedScopedDateSort(this.sortField, this.embeddedPath, shared);
  }

  @Override
  protected MqlLongComparator createComparator(int numHits, Pruning pruning) {
    return new EmbeddedScopedLongComparator(
        numHits,
        getField(),
        getReverse(),
        pruning,
        getNumericType(),
        getSelector(),
        this.nullEmptySortPosition,
        this.scope,
        getSelector() == SortedNumericSelector.Type.MAX);
  }
}
