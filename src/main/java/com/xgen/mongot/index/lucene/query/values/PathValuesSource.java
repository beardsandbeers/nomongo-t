package com.xgen.mongot.index.lucene.query.values;

import com.xgen.mongot.util.FieldPath;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DoubleValues;
import org.apache.lucene.search.DoubleValuesSource;
import org.apache.lucene.search.IndexSearcher;

public class PathValuesSource extends DoubleValuesSource {
  private final DoubleValuesSource fieldValue;
  private final Optional<DoubleValuesSource> alternate;
  private final double undefinedValue;
  private final FieldPath path;

  private PathValuesSource(
      DoubleValuesSource fieldValue,
      Optional<DoubleValuesSource> alternate,
      double undefinedValue,
      FieldPath path) {
    this.alternate = alternate;
    this.fieldValue = fieldValue;
    this.undefinedValue = undefinedValue;
    this.path = path;
  }

  /**
   * Use this method to create a PathValuesSource.
   *
   * @param fieldValue the value of the field wrapped as a DoubleValuesSource
   * @param undefinedValue the value to use if the field is not present in the document
   * @param path the path this PathValuesSource corresponds to
   */
  public static PathValuesSource create(
      DoubleValuesSource fieldValue, double undefinedValue, FieldPath path) {
    return new PathValuesSource(fieldValue, Optional.empty(), undefinedValue, path);
  }

  public static PathValuesSource create(
      DoubleValuesSource fieldValue,
      DoubleValuesSource alternate,
      double undefinedValue,
      FieldPath path) {
    return new PathValuesSource(fieldValue, Optional.of(alternate), undefinedValue, path);
  }

  @Override
  public DoubleValues getValues(LeafReaderContext ctx, DoubleValues scores) throws IOException {
    DoubleValues primary = this.fieldValue.getValues(ctx, scores);
    if (this.alternate.isEmpty()) {
      return DoubleValues.withDefault(primary, this.undefinedValue);
    }
    DoubleValues secondary =
        DoubleValues.withDefault(this.alternate.get().getValues(ctx, scores), this.undefinedValue);
    return new DoubleValues() {
      private DoubleValues selected = primary;

      @Override
      public boolean advanceExact(int doc) throws IOException {
        if (primary.advanceExact(doc)) {
          this.selected = primary;
          return true;
        }
        this.selected = secondary;
        return secondary.advanceExact(doc);
      }

      @Override
      public double doubleValue() throws IOException {
        return this.selected.doubleValue();
      }
    };
  }

  // Produced scorers do not need to know the relevancy scores of the matched documents, only the
  // values of fields in the documents.
  @Override
  public boolean needsScores() {
    return false;
  }

  @Override
  public DoubleValuesSource rewrite(IndexSearcher reader) throws IOException {
    var rewritten = this.fieldValue.rewrite(reader);
    return this.alternate.isPresent()
        ? create(rewritten, this.alternate.get().rewrite(reader), this.undefinedValue, this.path)
        : create(rewritten, this.undefinedValue, this.path);
  }

  @Override
  public String toString() {
    return this.path.toString();
  }

  @Override
  public boolean isCacheable(LeafReaderContext ctx) {
    return this.fieldValue.isCacheable(ctx)
        && this.alternate.stream().allMatch(v -> v.isCacheable(ctx));
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    PathValuesSource that = (PathValuesSource) o;
    return Double.compare(that.undefinedValue, this.undefinedValue) == 0
        && this.fieldValue.equals(that.fieldValue)
        && this.alternate.equals(that.alternate);
  }

  @Override
  public int hashCode() {
    return Objects.hash(this.fieldValue, this.alternate, this.undefinedValue);
  }
}
