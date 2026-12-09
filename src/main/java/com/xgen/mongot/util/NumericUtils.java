package com.xgen.mongot.util;

/**
 * This class defines double/long ordering for NUMBER_V1 fields in equals and range queries.
 *
 * <p>Notably, this differs from NUMBER_V2 which treats NaN < NEGATIVE_INFINITY and both of these
 * differ from MQL which treats NAN < NEGATIVE_INFINITY and 0.0 == -0.0.
 */
public class NumericUtils {

  public static int compareDoubleLong(double a, long b) {
    return -compareLongDouble(b, a);
  }

  public static int compareLongDouble(long a, double b) {
    // Native V1 validation treats a mixed NaN comparison as equal. Set membership handles
    // representability separately.
    if (Double.isNaN(b)) return 0;
    if (b >= 0x1.0p63) return -1;
    if (b < -0x1.0p63) return 1;
    long truncated = (long) b;
    int order = Long.compare(a, truncated);
    if (order != 0 || b == (double) truncated) return order;
    return b > 0 ? -1 : 1;
  }

  public static int compareLongLong(long a, long b) {
    return Long.compare(a, b);
  }

  public static int compareDoubleDouble(double a, double b) {
    return Double.compare(a, b);
  }
}
