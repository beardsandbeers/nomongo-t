package com.xgen.mongot.index.query.points;

import com.xgen.mongot.util.bson.parser.BsonParseContext;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import org.bson.BsonValue;

public sealed interface NumericPoint extends Point, Comparable<NumericPoint>
    permits DoublePoint, LongPoint {

  static NumericPoint fromBson(BsonParseContext context, BsonValue value)
      throws BsonParseException {
    return switch (value.getBsonType()) {
      case INT32 -> new LongPoint(value.asInt32().getValue());
      case INT64 -> new LongPoint(value.asInt64().getValue());
      case DOUBLE -> new DoublePoint(value.asDouble().getValue());
      default -> context.handleUnexpectedType("number", value.getBsonType());
    };
  }

  /**
   * Returns double storage-level value representation. See numeric-index-representation.md for
   * details.
   */
  long getDoubleValueRepresentation();

  /**
   * Returns long storage-level value representation. See numeric-index-representation.md for
   * details.
   */
  long getLongValueRepresentation();

  /** True when a stored integer can equal this operand without rounding or saturation. */
  default boolean hasExactLongRepresentation() {
    return switch (this) {
      case LongPoint ignored -> true;
      case DoublePoint point ->
          point.value() >= -0x1.0p63
              && point.value() < 0x1.0p63
              && point.value() == Math.rint(point.value());
    };
  }

  default boolean hasExactDoubleRepresentation() {
    return switch (this) {
      case DoublePoint ignored -> true;
      case LongPoint point ->
          com.xgen.mongot.util.NumericUtils.compareLongDouble(point.value(), (double) point.value())
              == 0;
    };
  }

  @Override
  default Point.Type getType() {
    return Point.Type.NUMBER;
  }
}
