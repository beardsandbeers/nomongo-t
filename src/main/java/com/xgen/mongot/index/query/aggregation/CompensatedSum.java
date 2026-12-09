package com.xgen.mongot.index.query.aggregation;

import java.util.function.LongConsumer;

/** A double sum and the rounding residual needed by subsequent additions and reductions. */
record CompensatedSum(double high, double low) {
  static final CompensatedSum ZERO = new CompensatedSum(0.0, 0.0);

  CompensatedSum add(double value) {
    double sum = this.high + value;
    if (!Double.isFinite(sum)) {
      // Preserve NaN and infinity arithmetic without creating a spurious NaN from inf - inf.
      return new CompensatedSum(sum, 0.0);
    }
    double correction = this.low + roundingError(this.high, value, sum);
    double high = sum + correction;
    return new CompensatedSum(
        high, Double.isFinite(high) ? roundingError(sum, correction, high) : 0.0);
  }

  private static double roundingError(double a, double b, double sum) {
    return Math.abs(a) >= Math.abs(b) ? (a - sum) + b : (b - sum) + a;
  }

  CompensatedSum add(long value) {
    if (value >= -(1L << 53) && value <= (1L << 53)) {
      return add((double) value);
    }
    // Both parts are exactly representable, including for Long.MIN_VALUE and Long.MAX_VALUE.
    return add((value >> 32) * 0x1.0p32).add((double) (value & 0xffff_ffffL));
  }

  CompensatedSum add(CompensatedSum other) {
    return add(other.high).add(other.low);
  }

  /** Keep dense primitive arrays per bucket and charge both to the aggregation heap accountant. */
  static final class Buckets {
    private final DoubleArray highs;
    private final DoubleArray lows;

    Buckets(LongConsumer ramDeltaBytes) {
      this.highs = new DoubleArray(8, ramDeltaBytes);
      this.lows = new DoubleArray(0, ramDeltaBytes);
    }

    CompensatedSum get(int ord) {
      return ord < this.highs.size()
          ? new CompensatedSum(
              this.highs.get(ord), ord < this.lows.size() ? this.lows.get(ord) : 0.0)
          : ZERO;
    }

    void set(int ord, CompensatedSum value) {
      this.highs.set(ord, value.high);
      // Exact buckets need no residual storage until they accumulate rounding error.
      if (value.low != 0.0 || ord < this.lows.size()) {
        this.lows.set(ord, value.low);
      }
    }

    void merge(Buckets other) {
      for (int ord = 0; ord < other.highs.size(); ord++) {
        set(ord, get(ord).add(other.get(ord)));
      }
    }
  }
}
