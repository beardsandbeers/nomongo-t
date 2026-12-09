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

  public NumericRangeBound(
      Optional<NumericPoint> lower,
      Optional<NumericPoint> upper,
      boolean lowerInclusive,
      boolean upperInclusive) {
    super(lower, upper, lowerInclusive, upperInclusive);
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
    if (expressions.isEmpty() || lower.isEmpty() || upper.isEmpty()) {
      return create(context, lower, upper, lowerInclusive, upperInclusive);
    }
    long computedPaths =
        paths.stream().filter(path -> expressions.contains(path.toString())).count();
    if (computedPaths < paths.size()) {
      RangeBound.validate(context, lower, upper, lowerInclusive, upperInclusive);
    }
    if (computedPaths > 0) {
      int order =
          MqlComparator.compare(lower.get().toBson().asNumber(), upper.get().toBson().asNumber());
      validateOrder(context, order, lowerInclusive, upperInclusive);
    }
    return new NumericRangeBound(lower, upper, lowerInclusive, upperInclusive);
  }

  @Override
  public ValueType getType() {
    return ValueType.NUMBER;
  }
}
