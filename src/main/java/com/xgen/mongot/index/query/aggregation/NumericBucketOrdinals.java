package com.xgen.mongot.index.query.aggregation;

import com.google.common.primitives.ImmutableLongArray;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.lucene.field.FieldName.TypeField;
import com.xgen.mongot.index.lucene.query.pushdown.MqlComparator;
import com.xgen.mongot.index.lucene.util.LuceneDoubleConversionUtils;
import com.xgen.mongot.util.FieldPath;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import org.apache.lucene.facet.MultiLongValues;
import org.apache.lucene.facet.MultiLongValuesSource;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedNumericDocValues;
import org.bson.BsonDouble;
import org.bson.BsonNumber;

/**
 * Sorted bucket ordinals for multiple columns backing the same dotted path. Each column compares
 * values in its own encoding. Merging ordinals preserves Lucene's sorted multi-value contract
 * without buffering a document's values.
 */
public final class NumericBucketOrdinals extends MultiLongValuesSource {
  private static final long LEGACY_NAN = LuceneDoubleConversionUtils.toLong(Double.NaN);

  public record Column(String name, ImmutableLongArray edges, boolean legacyDoubleOrder) {
    public Column(String name, ImmutableLongArray edges) {
      this(name, edges, false);
    }

    /** Encodes BSON boundaries for a V2 numeric column without losing integer precision. */
    public static Column exactNumeric(
        FieldPath path, Optional<FieldPath> root, TypeField type, List<BsonNumber> boundaries) {
      return exactNumeric(type.getLuceneFieldName(path, root), type, boundaries);
    }

    public static Column exactNumeric(String name, TypeField type, List<BsonNumber> boundaries) {
      var edges = ImmutableLongArray.builder(boundaries.size());
      for (var boundary : boundaries) {
        if (type == TypeField.NUMBER_DOUBLE_V2 || type == TypeField.NUMBER_DOUBLE_FACET) {
          // Encode the first representable double at or above the BSON boundary. A cast
          // alone can round large int64 boundaries down into the preceding bucket.
          double rounded = boundary.doubleValue();
          double ceiling =
              !boundary.isDouble() && MqlComparator.compare(new BsonDouble(rounded), boundary) < 0
                  ? Math.nextUp(rounded)
                  : rounded;
          edges.add(
              type == TypeField.NUMBER_DOUBLE_V2
                  ? LuceneDoubleConversionUtils.toMqlSortableLong(ceiling)
                  : legacyDoubleKey(ceiling));
        } else if (!boundary.isDouble()) {
          edges.add(boundary.longValue());
        } else {
          double bound = boundary.doubleValue();
          // All longs are above NaN. Bounds at 2^63 or beyond are above every long,
          // so an int64 value can never cross those trailing edges.
          if (Double.isNaN(bound)) {
            edges.add(Long.MIN_VALUE);
          } else if (bound < 0x1.0p63) {
            edges.add((long) Math.ceil(bound));
          }
        }
      }
      return new Column(name, edges.build(), type == TypeField.NUMBER_DOUBLE_FACET);
    }

    private static long legacyDoubleKey(double value) {
      return Double.isNaN(value) ? Long.MIN_VALUE : LuceneDoubleConversionUtils.toLong(value);
    }

    long bucket(long value) {
      // Upper bound also handles adjacent boundaries that coincide in just one representation.
      @Var int low = 0;
      @Var int high = this.edges.length();
      while (low < high) {
        int mid = (low + high) >>> 1;
        if (this.edges.get(mid) <= value) {
          low = mid + 1;
        } else {
          high = mid;
        }
      }
      // Values before the first boundary map to -1, values past the last to its index.
      return low - 1;
    }
  }

  private final List<Column> columns;

  public NumericBucketOrdinals(
      FieldPath path, Optional<FieldPath> root, List<BsonNumber> boundaries) {
    this(
        List.of(
            Column.exactNumeric(path, root, TypeField.NUMBER_INT64_V2, boundaries),
            Column.exactNumeric(path, root, TypeField.NUMBER_DOUBLE_V2, boundaries)));
  }

  public NumericBucketOrdinals(List<Column> columns) {
    this.columns = List.copyOf(columns);
  }

  private static final class Cursor {
    private final Column column;
    private final SortedNumericDocValues values;
    private int remaining;
    private long next;
    private int leadingNaNs;

    Cursor(Column column, LeafReaderContext leaf) throws IOException {
      this.column = column;
      this.values = DocValues.getSortedNumeric(leaf.reader(), column.name());
    }

    int position(int doc) throws IOException {
      this.remaining = this.values.advanceExact(doc) ? this.values.docValueCount() : 0;
      // Legacy doubles store NaNs last. Emit them first to preserve MongoDB's ordering across
      // all the columns, including multi-valued documents in indexes written before this change.
      this.leadingNaNs = 0;
      if (this.column.legacyDoubleOrder() && this.remaining > 1) {
        for (int i = 0; i < this.remaining; ++i) {
          if (this.values.nextValue() == LEGACY_NAN) {
            this.leadingNaNs = this.remaining - i;
            break;
          }
        }
        this.values.advanceExact(doc);
      }
      readNext();
      return this.remaining;
    }

    long take() throws IOException {
      long result = this.next;
      this.remaining--;
      readNext();
      return result;
    }

    private void readNext() throws IOException {
      if (this.remaining == 0) {
        this.next = Long.MAX_VALUE;
      } else if (this.leadingNaNs > 0) {
        this.leadingNaNs--;
        this.next = this.column.bucket(Long.MIN_VALUE);
      } else {
        long value = this.values.nextValue();
        this.next =
            this.column.bucket(
                this.column.legacyDoubleOrder() && value == LEGACY_NAN ? Long.MIN_VALUE : value);
      }
    }
  }

  @Override
  public MultiLongValues getValues(LeafReaderContext leaf) throws IOException {
    var cursors = new Cursor[this.columns.size()];
    for (int i = 0; i < cursors.length; i++) {
      cursors[i] = new Cursor(this.columns.get(i), leaf);
    }
    return new MultiLongValues() {
      private long count;

      @Override
      public boolean advanceExact(int doc) throws IOException {
        this.count = 0;
        for (var cursor : cursors) {
          this.count += cursor.position(doc);
        }
        return this.count > 0;
      }

      @Override
      public long getValueCount() {
        return this.count;
      }

      @Override
      public long nextValue() throws IOException {
        @Var Cursor first = cursors[0];
        for (var cursor : cursors) {
          if (cursor.next < first.next) {
            first = cursor;
          }
        }
        return first.take();
      }
    };
  }

  @Override
  public boolean isCacheable(LeafReaderContext leaf) {
    return this.columns.stream().allMatch(column -> DocValues.isCacheable(leaf, column.name()));
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof NumericBucketOrdinals that && this.columns.equals(that.columns);
  }

  @Override
  public int hashCode() {
    return this.columns.hashCode();
  }

  @Override
  public String toString() {
    return "buckets " + this.columns.stream().map(Column::name).toList();
  }
}
