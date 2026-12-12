package com.xgen.mongot.index.query.operators.bound;

import com.xgen.mongot.index.lucene.query.pushdown.MqlComparator;
import com.xgen.mongot.index.query.operators.type.ValueType;
import com.xgen.mongot.index.query.points.NumericPoint;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.parser.BsonParseContext;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import java.util.List;
import java.util.Optional;

public final class NumericRangeBound extends RangeBound<NumericPoint> {

  private record OrderingErrors(
      BsonParseContext source, Optional<String> physical, Optional<String> computed) {}

  private final Optional<OrderingErrors> orderingErrors;

  public NumericRangeBound(
      Optional<NumericPoint> lower,
      Optional<NumericPoint> upper,
      boolean lowerInclusive,
      boolean upperInclusive) {
    this(lower, upper, lowerInclusive, upperInclusive, Optional.empty());
  }

  private NumericRangeBound(
      Optional<NumericPoint> lower,
      Optional<NumericPoint> upper,
      boolean lowerInclusive,
      boolean upperInclusive,
      Optional<OrderingErrors> orderingErrors) {
    super(lower, upper, lowerInclusive, upperInclusive);
    this.orderingErrors = orderingErrors;
  }

  /** A dotted declaration can shadow a physical field in a different document scope. */
  public Optional<String> errorForResolvedPath(boolean computed) {
    if (this.orderingErrors.isEmpty()) return Optional.empty();
    var errors = this.orderingErrors.get();
    var error = computed ? errors.computed() : errors.physical();
    return error.map(reason -> errors.source().deserializationException(reason).getMessage());
  }

  public static NumericRangeBound create(
      BsonParseContext context,
      Optional<NumericPoint> lower,
      Optional<NumericPoint> upper,
      boolean lowerInclusive,
      boolean upperInclusive)
      throws BsonParseException {
    RangeBound.validate(context, lower, upper, lowerInclusive, upperInclusive);
    return new NumericRangeBound(lower, upper, lowerInclusive, upperInclusive);
  }

  /** Every path in the disjunction must accept the interval under its own numeric ordering. */
  public static NumericRangeBound create(
      BsonParseContext context,
      Optional<NumericPoint> lower,
      Optional<NumericPoint> upper,
      boolean lowerInclusive,
      boolean upperInclusive,
      List<FieldPath> paths)
      throws BsonParseException {
    var expressions = context.expressionFields();
    if (expressions.isEmpty()
        || lower.isEmpty()
        || upper.isEmpty()
        || paths.stream().noneMatch(path -> expressions.contains(path.toString()))) {
      return create(context, lower, upper, lowerInclusive, upperInclusive);
    }
    var physicalError = nativeOrderError(lower, upper, lowerInclusive, upperInclusive);
    int order =
        MqlComparator.compare(lower.get().toBson().asNumber(), upper.get().toBson().asNumber());
    var computedError = orderError(order, lowerInclusive, upperInclusive);
    if (physicalError.isPresent()
        && paths.stream().anyMatch(path -> !expressions.contains(path.toString()))) {
      return context.handleSemanticError(physicalError.get());
    }
    if (computedError.isPresent()
        && (computedError.equals(physicalError)
            || paths.stream()
                .anyMatch(path -> path.isAtRoot() && expressions.contains(path.toString())))) {
      return context.handleSemanticError(computedError.get());
    }

    // Only the index knows the owner of a dotted declaration. When the orderings
    // disagree on validity or on the error reason, resolve the diagnostic at query opening.
    var errors =
        physicalError.isPresent() || computedError.isPresent()
            ? Optional.of(new OrderingErrors(context, physicalError, computedError))
            : Optional.<OrderingErrors>empty();
    return new NumericRangeBound(lower, upper, lowerInclusive, upperInclusive, errors);
  }

  @Override
  public ValueType getType() {
    return ValueType.NUMBER;
  }
}
