package com.xgen.mongot.index.lucene.query.range;

import com.xgen.mongot.index.query.operators.bound.RangeBound;
import com.xgen.mongot.index.query.points.DoublePoint;
import com.xgen.mongot.index.query.points.LongPoint;
import com.xgen.mongot.index.query.points.NumericPoint;

/**
 * Take a RangeBoundDefinition and transform it into a Long. Depends on if this is a lower or an
 * upper bound, if this bound is inclusive or exclusive, and if the bound was specified as a long or
 * as a double.
 */
public class RangeBoundToLongTransformer {

  private static final long MIN_VALUE = Long.MIN_VALUE;
  private static final long MAX_VALUE = Long.MAX_VALUE;

  public static long getLower(RangeBound<NumericPoint> bound) {
    if (bound.getLower().isEmpty()) {
      // If the lower bound is undefined, the lower bound is the minimum representable value.
      return MIN_VALUE;
    }
    return getValue(bound.getLower().get(), bound.lowerInclusive(), true);
  }

  public static long getUpper(RangeBound<NumericPoint> bound) {
    if (bound.getUpper().isEmpty()) {
      // If the upper bound is undefined, the upper bound is the maximum representable value.
      return MAX_VALUE;
    }
    return getValue(bound.getUpper().get(), bound.upperInclusive(), false);
  }

  private static long getValue(NumericPoint point, boolean inclusive, boolean lower) {
    long rounded;
    if (point instanceof LongPoint integer) {
      rounded = integer.value();
    } else {
      double value = ((DoublePoint) point).value();
      if (value >= 0x1.0p63) {
        return Long.MAX_VALUE;
      }
      if (value < -0x1.0p63) {
        return Long.MIN_VALUE;
      }
      rounded = (long) (lower ? Math.ceil(value) : Math.floor(value));
      if (value != (double) rounded) {
        return rounded;
      }
    }
    if (inclusive) {
      return rounded;
    }
    return lower ? Math.incrementExact(rounded) : Math.decrementExact(rounded);
  }
}
