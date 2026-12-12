package com.xgen.mongot.index.lucene.query.range;

import com.xgen.mongot.index.query.operators.bound.RangeBound;
import com.xgen.mongot.index.query.points.DoublePoint;
import com.xgen.mongot.index.query.points.LongPoint;
import com.xgen.mongot.index.query.points.NumericPoint;
import com.xgen.mongot.util.NumericUtils;

/**
 * Take a RangeBoundDefinition and transform it into a Double. Depends on if this is a lower or an
 * upper bound, if this bound is inclusive or exclusive, and if the bound was specified as a long or
 * as a double. Both signs of zero share one physical lookup key. Canonicalize the transformed
 * endpoints before checking whether the representable interval is empty.
 */
public class RangeBoundToDoubleTransformer {

  private static final double MIN_VALUE = Double.NEGATIVE_INFINITY;
  private static final double MAX_VALUE = Double.POSITIVE_INFINITY;

  public static double getLower(RangeBound<NumericPoint> bound) {
    if (bound.getLower().isEmpty()) {
      // If the lower bound is undefined, the lower bound is the minimum representable value.
      return MIN_VALUE;
    }
    return getValue(bound.getLower().get(), bound.lowerInclusive(), true) + 0.0;
  }

  public static double getUpper(RangeBound<NumericPoint> bound) {
    if (bound.getUpper().isEmpty()) {
      // If the upper bound is undefined, the upper bound is the maximum representable value.
      return MAX_VALUE;
    }
    return getValue(bound.getUpper().get(), bound.upperInclusive(), false) + 0.0;
  }

  private static double getValue(NumericPoint point, boolean inclusive, boolean lower) {
    if (point instanceof LongPoint integer) {
      double nearest = (double) integer.value();
      int order = NumericUtils.compareLongDouble(integer.value(), nearest);
      if (lower && (order > 0 || (order == 0 && !inclusive))) {
        return Math.nextUp(nearest);
      }
      if (!lower && (order < 0 || (order == 0 && !inclusive))) {
        return Math.nextDown(nearest);
      }
      return nearest;
    }
    double value = ((DoublePoint) point).value();
    if (inclusive) {
      return value;
    }
    return lower ? Math.nextUp(value) : Math.nextDown(value);
  }
}
