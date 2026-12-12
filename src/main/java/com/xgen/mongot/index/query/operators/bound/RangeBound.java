package com.xgen.mongot.index.query.operators.bound;

import com.google.common.base.Objects;
import com.xgen.mongot.index.query.operators.type.ValueType;
import com.xgen.mongot.index.query.points.DoublePoint;
import com.xgen.mongot.index.query.points.Point;
import com.xgen.mongot.util.bson.parser.BsonParseContext;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import java.util.Optional;

public abstract sealed class RangeBound<P extends Point & Comparable<P>>
    permits BooleanRangeBound,
        DateRangeBound,
        NumericRangeBound,
        ObjectIdRangeBound,
        StringRangeBound,
        UuidRangeBound {

  private final Optional<P> lower;
  private final Optional<P> upper;
  private final boolean lowerInclusive;
  private final boolean upperInclusive;

  RangeBound(Optional<P> lower, Optional<P> upper, boolean lowerInclusive, boolean upperInclusive) {
    this.lower = lower;
    this.upper = upper;
    this.lowerInclusive = lowerInclusive;
    this.upperInclusive = upperInclusive;
  }

  static <P extends Comparable<P>> void validate(
      BsonParseContext context,
      Optional<P> lower,
      Optional<P> upper,
      boolean lowerInclusive,
      boolean upperInclusive)
      throws BsonParseException {
    var error = nativeOrderError(lower, upper, lowerInclusive, upperInclusive);
    if (error.isPresent()) {
      context.handleSemanticError(error.get());
    }
  }

  static <P extends Comparable<P>> Optional<String> nativeOrderError(
      Optional<P> lower, Optional<P> upper, boolean lowerInclusive, boolean upperInclusive) {
    if (lower.isEmpty() || upper.isEmpty()) return Optional.empty();
    int order = lower.get().compareTo(upper.get());
    if (order == 0
        && (lower.get().equals(new DoublePoint(Double.NaN))
            != upper.get().equals(new DoublePoint(Double.NaN)))) {
      // The native mixed comparison gives a false equality between NaN and any integer.
      return Optional.empty();
    }
    return orderError(order, lowerInclusive, upperInclusive);
  }

  static Optional<String> orderError(int order, boolean lowerInclusive, boolean upperInclusive) {
    if (order > 0) {
      return Optional.of("gt/gte must not be greater than lt/lte");
    }
    if (order == 0 && (!lowerInclusive || !upperInclusive)) {
      return Optional.of("bounds must both be inclusive if they are equal");
    }
    return Optional.empty();
  }

  public abstract ValueType getType();

  public Optional<P> getLower() {
    return this.lower;
  }

  public Optional<P> getUpper() {
    return this.upper;
  }

  public boolean upperInclusive() {
    return this.upperInclusive;
  }

  public boolean lowerInclusive() {
    return this.lowerInclusive;
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    RangeBound<?> that = (RangeBound<?>) o;
    return this.lowerInclusive == that.lowerInclusive
        && this.upperInclusive == that.upperInclusive
        && Objects.equal(this.lower, that.lower)
        && Objects.equal(this.upper, that.upper);
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(this.lower, this.upper, this.lowerInclusive, this.upperInclusive);
  }

  @Override
  public String toString() {
    return String.format(
        "%s%s, %s%s",
        this.lowerInclusive() ? "[" : "(",
        this.getLower().map(Object::toString).orElse("MIN_RANGE_VALUE"),
        this.getUpper().map(Object::toString).orElse("MAX_RANGE_VALUE"),
        this.upperInclusive() ? "]" : ")");
  }
}
