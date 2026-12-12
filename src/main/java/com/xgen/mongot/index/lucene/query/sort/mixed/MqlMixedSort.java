package com.xgen.mongot.index.lucene.query.sort.mixed;

import com.xgen.mongot.index.lucene.field.FieldName.TypeField;
import com.xgen.mongot.index.lucene.query.sort.comparator.ScopeFilters;
import com.xgen.mongot.index.query.sort.BucketSort;
import com.xgen.mongot.index.query.sort.MongotSortField;
import com.xgen.mongot.index.query.sort.SortKeyMetadata;
import com.xgen.mongot.index.query.sort.SortOptions;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.util.FieldPath;
import java.util.Optional;
import java.util.function.Consumer;
import org.apache.lucene.index.IndexSorter;
import org.apache.lucene.search.FieldComparator;
import org.apache.lucene.search.FieldComparatorSource;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.SortField;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.jetbrains.annotations.Nullable;

/**
 * A custom sort that mimics MQL sort semantics on heterogeneous fields. See <a
 * href="https://www.mongodb.com/docs/v5.3/reference/bson-type-comparison-order/">BSON Sort
 * Order</a>
 */
public class MqlMixedSort extends SortField implements BucketSort, SortKeyMetadata {
  private final SortOptions options;
  private final FieldPath field;
  private final Optional<FieldPath> embeddedRoot;
  private final Optional<ScopeFilters> scope;
  private final boolean exactNumbers;

  /** Constructs the physical index sort with its existing on-disk representation. */
  public MqlMixedSort(MongotSortField sortField, Optional<FieldPath> embeddedRoot) {
    this(new ComparatorSpec(sortField, embeddedRoot, Optional.empty(), false), null);
  }

  private MqlMixedSort(ComparatorSpec spec) {
    this(spec, new QueryComparatorSource(spec));
  }

  private MqlMixedSort(ComparatorSpec spec, @Nullable QueryComparatorSource source) {
    super(
        spec.sortField().field().toString(),
        source,
        spec.sortField().options().order().isReverse());
    MongotSortField sortField = spec.sortField();
    this.options = sortField.options();
    this.field = sortField.field();
    this.embeddedRoot = spec.path();
    this.scope = spec.filters();
    this.exactNumbers = spec.exactNumbers();
  }

  public static MqlMixedSort forQuery(MongotSortField field, Optional<FieldPath> embeddedRoot) {
    return new MqlMixedSort(new ComparatorSpec(field, embeddedRoot, Optional.empty(), false));
  }

  public static MqlMixedSort exactNumeric(MongotSortField field, Optional<FieldPath> embeddedRoot) {
    return new MqlMixedSort(new ComparatorSpec(field, embeddedRoot, Optional.empty(), true));
  }

  @Override
  public SortField forBuckets(Consumer<Runnable> onLeafChange) {
    if (this.scope.isEmpty()) {
      return this;
    }
    var shared = this.scope.get().forBuckets(onLeafChange);
    return shared == this.scope.get()
        ? this
        : new MqlMixedSort(
            new ComparatorSpec(
                new MongotSortField(this.field, this.options),
                this.embeddedRoot,
                Optional.of(shared),
                this.exactNumbers));
  }

  @Override
  public boolean usesExactNumericOrder() {
    return this.exactNumbers;
  }

  /**
   * A multi-type sort scoped to the matching children of an {@code embeddedDocuments} block. Each
   * per-type comparator reads a block-join-reduced (MIN ascending / MAX descending) view of its
   * doc-values over the parent's matching children, and the composite comparator resolves
   * cross-type ordering by bracket over those reduced values. See CLOUDP-441316.
   */
  public static MqlMixedSort scoped(
      MongotSortField sortField, FieldPath embeddedPath, ScopeFilters scope) {
    return scoped(sortField, embeddedPath, scope, false);
  }

  public static MqlMixedSort scoped(
      MongotSortField sortField, FieldPath embeddedPath, ScopeFilters scope, boolean exactNumbers) {
    return new MqlMixedSort(
        new ComparatorSpec(sortField, Optional.of(embeddedPath), Optional.of(scope), exactNumbers));
  }

  @Override
  public FieldComparator<BsonValue> getComparator(int numHits, Pruning unused) {
    return CompositeComparator.create(
        createMixedFieldComparators(),
        (UserFieldSortOptions) this.options,
        numHits,
        this.exactNumbers);
  }

  @Override
  public @Nullable IndexSorter getIndexSorter() {
    return getComparatorSource() == null
        ? new MqlMixedIndexSorter(this, (UserFieldSortOptions) this.options)
        : null;
  }

  private record ComparatorSpec(
      MongotSortField sortField,
      Optional<FieldPath> path,
      Optional<ScopeFilters> filters,
      boolean exactNumbers) {}

  /**
   * Lucene compares sort fields to decide whether it can stop collecting early. Persisted mixed
   * sort fields omit the writer's comparator semantics, including noData placement and document
   * scope. Give query sorts their full identity so they cannot match that generic descriptor.
   */
  private static final class QueryComparatorSource extends FieldComparatorSource {
    private final ComparatorSpec spec;

    private QueryComparatorSource(ComparatorSpec spec) {
      this.spec = spec;
    }

    @Override
    public FieldComparator<BsonValue> newComparator(
        String field, int numHits, Pruning pruning, boolean reversed) {
      return new MqlMixedSort(this.spec, this).getComparator(numHits, pruning);
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof QueryComparatorSource source && this.spec.equals(source.spec);
    }

    @Override
    public int hashCode() {
      return this.spec.hashCode();
    }
  }

  MixedFieldComparator[] createMixedFieldComparators() {
    return new MixedFieldComparator[] {
      mixedComparator(TypeField.NUMBER_DOUBLE_V2, BsonType.DOUBLE),
      mixedComparator(TypeField.NUMBER_INT64_V2, BsonType.INT64),
      mixedComparator(TypeField.DATE_V2, BsonType.DATE_TIME),
      mixedComparator(TypeField.TOKEN, BsonType.STRING),
      mixedComparator(TypeField.BOOLEAN, BsonType.BOOLEAN),
      mixedComparator(TypeField.UUID, BsonType.BINARY),
      mixedComparator(TypeField.NULL, BsonType.NULL),
      mixedComparator(TypeField.OBJECT_ID, BsonType.OBJECT_ID),
    };
  }

  private MixedFieldComparator mixedComparator(TypeField typeField, BsonType bsonType) {
    return new MixedFieldComparator(typeField, bsonType, this.field, this.embeddedRoot, this.scope);
  }
}
