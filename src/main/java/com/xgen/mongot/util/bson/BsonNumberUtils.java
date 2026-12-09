package com.xgen.mongot.util.bson;

import static com.xgen.mongot.util.NumericUtils.compareDoubleDouble;
import static com.xgen.mongot.util.NumericUtils.compareLongLong;

import com.xgen.mongot.util.Check;
import org.bson.BsonNumber;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BsonNumberUtils {
  private static final Logger logger = LoggerFactory.getLogger(BsonNumberUtils.class);

  /** Compares two BsonNumbers. */
  public static int compare(BsonNumber n1, BsonNumber n2) {
    return switch (n1.getBsonType()) {
      case INT32 -> compareLong(n1.asInt32().longValue(), n2);
      case INT64 -> compareLong(n1.asInt64().getValue(), n2);
      case DOUBLE -> compareDouble(n1.asDouble().getValue(), n2);
      case DECIMAL128 -> throw new IllegalArgumentException("Cannot compare decimal128.");
      default -> {
        logger.error("Unexpected BsonType: {}", n1.getBsonType());
        yield Check.unreachable("Unexpected BsonType");
      }
    };
  }

  private static int compareLong(long n1, BsonNumber n2) {
    return switch (n2.getBsonType()) {
      case INT32 -> compareLongLong(n1, n2.asInt32().longValue());
      case INT64 -> compareLongLong(n1, n2.asInt64().getValue());
      case DOUBLE -> compareLegacyMixed(n1, n2.asDouble().getValue());
      case DECIMAL128 -> throw new IllegalArgumentException("Cannot compare decimal128.");
      default -> {
        logger.error("Unexpected BsonType: {}", n2.getBsonType());
        yield Check.unreachable("Unexpected BsonType");
      }
    };
  }

  private static int compareDouble(double n1, BsonNumber n2) {
    return switch (n2.getBsonType()) {
      case INT32 -> -compareLegacyMixed(n2.asInt32().longValue(), n1);
      case INT64 -> -compareLegacyMixed(n2.asInt64().getValue(), n1);
      case DOUBLE -> compareDoubleDouble(n1, n2.asDouble().getValue());
      case DECIMAL128 -> throw new IllegalArgumentException("Cannot compare decimal128.");
      default -> {
        logger.error("Unexpected BsonType: {}", n2.getBsonType());
        yield Check.unreachable("Unexpected BsonType");
      }
    };
  }

  // Single-representation facets historically validate mixed BSON edges after double promotion.
  // Exact multi-representation facets validate with MqlComparator instead.
  private static int compareLegacyMixed(long integer, double floating) {
    return integer < floating ? -1 : integer > floating ? 1 : 0;
  }
}
