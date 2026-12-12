package com.xgen.mongot.index.lucene.query.sort;

import com.xgen.mongot.index.lucene.query.sort.mixed.SortUtil;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.sort.BucketSort;
import com.xgen.mongot.index.query.sort.SortKeyMetadata;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import java.io.IOException;
import java.util.Objects;
import java.util.function.Consumer;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.FieldComparator;
import org.apache.lucene.search.FieldComparatorSource;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.SimpleFieldComparator;
import org.apache.lucene.search.SortField;
import org.bson.BsonInt64;
import org.bson.BsonNull;
import org.bson.BsonValue;
import org.jetbrains.annotations.Nullable;

/** BSON-valued sort with no competitive iterator over the shadowed physical field. */
public final class ComputedSort extends SortField implements BucketSort, SortKeyMetadata {
  private final Leaves leaves;
  private final UserFieldSortOptions options;

  public interface Values {
    BsonValue get(int doc) throws IOException;
  }

  public interface Leaves {
    Values open(LeafReaderContext leaf) throws IOException;
  }

  public ComputedSort(String field, UserFieldSortOptions options, Leaves leaves) {
    super(
        field,
        new FieldComparatorSource() {
          @Override
          public FieldComparator<BsonValue> newComparator(
              String field, int hits, Pruning pruning, boolean reversed) {
            return new SimpleFieldComparator<BsonValue>() {
              private final BsonValue[] slots = new BsonValue[hits];
              private BsonValue top = BsonNull.VALUE;
              private BsonValue bottom = BsonNull.VALUE;
              private @Nullable Values values;

              private BsonValue key(int doc) throws IOException {
                var v = Objects.requireNonNull(this.values).get(doc);
                if (v == ComputedFields.MISSING || v.isNull()) {
                  return options.nullEmptySortPosition().getNullMissingSortValue();
                }
                if (v.isInt32()) {
                  return new BsonInt64(v.asInt32().longValue());
                }
                if (!v.isNumber() && !v.isDateTime()) {
                  throw new ComputedFields.EvaluationException(
                      "Expected numeric or date computed sort key at " + field);
                }
                return v;
              }

              @Override
              public int compareValues(BsonValue a, BsonValue b) {
                return SortUtil.mqlMixedCompare(a, b, options.nullEmptySortPosition(), true);
              }

              @Override
              protected void doSetNextReader(LeafReaderContext leaf) throws IOException {
                this.values = leaves.open(leaf);
              }

              @Override
              public int compare(int a, int b) {
                return compareValues(this.slots[a], this.slots[b]);
              }

              @Override
              public BsonValue value(int slot) {
                return this.slots[slot];
              }

              @Override
              public void setTopValue(BsonValue v) {
                this.top = v;
              }

              @Override
              public void setBottom(int slot) {
                this.bottom = this.slots[slot];
              }

              @Override
              public int compareTop(int doc) throws IOException {
                return compareValues(this.top, key(doc));
              }

              @Override
              public int compareBottom(int doc) throws IOException {
                return compareValues(this.bottom, key(doc));
              }

              @Override
              public void copy(int slot, int doc) throws IOException {
                this.slots[slot] = key(doc);
              }

              @Override
              public void setScorer(Scorable scorer) {}
            };
          }
        },
        options.order().isReverse());
    this.leaves = leaves;
    this.options = options;
  }

  @Override
  public boolean usesExactNumericOrder() {
    return true;
  }

  @Override
  public SortField forBuckets(Consumer<Runnable> onLeafChange) {
    class Shared implements Leaves, Values {
      private @Nullable Values current;
      private int last = -1;
      private BsonValue value = ComputedFields.MISSING;

      void reset() {
        this.current = null;
        this.last = -1;
        this.value = ComputedFields.MISSING;
      }

      @Override
      public Values open(LeafReaderContext leaf) throws IOException {
        if (this.current == null) {
          this.current = leaves.open(leaf);
        }
        return this;
      }

      @Override
      public BsonValue get(int doc) throws IOException {
        if (this.last != doc) {
          this.value = Objects.requireNonNull(this.current).get(doc);
          this.last = doc;
        }
        return this.value;
      }
    }
    var shared = new Shared();
    onLeafChange.accept(shared::reset);
    return new ComputedSort(getField(), this.options, shared);
  }
}
