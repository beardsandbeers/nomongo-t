package com.xgen.mongot.index.query;

import com.xgen.mongot.index.lucene.query.pushdown.MqlComparator;
import java.math.BigDecimal;
import java.math.RoundingMode;
import org.bson.BsonDateTime;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonNull;
import org.bson.BsonValue;

/** Numeric and date operations shared by computed predicates and sort keys. */
public final class ComputedNumbers {
  private ComputedNumbers() {}

  public static int compare(BsonValue left, BsonValue right) {
    int brackets = Integer.compare(bracket(left), bracket(right));
    if (brackets != 0) {
      return brackets;
    }
    if (left == ComputedFields.MISSING || left.isNull()) {
      return 0;
    }
    if (left.isBoolean()) {
      return Boolean.compare(left.asBoolean().getValue(), right.asBoolean().getValue());
    }
    if (left.isDateTime()) {
      return Long.compare(left.asDateTime().getValue(), right.asDateTime().getValue());
    }
    return MqlComparator.compare(left.asNumber(), right.asNumber());
  }

  private static int bracket(BsonValue v) {
    if (v == ComputedFields.MISSING) {
      return 0;
    }
    if (v.isNull()) {
      return 1;
    }
    if (v.isNumber()) {
      return 2;
    }
    if (v.isBoolean()) {
      return 3;
    }
    if (v.isDateTime()) {
      return 4;
    }
    throw new IllegalArgumentException("Expected numeric, date or condition operand");
  }

  private static boolean integer(BsonValue v) {
    return v.isInt32() || v.isInt64();
  }

  private static long millis(BsonValue value) {
    if (integer(value)) return value.asNumber().longValue();
    if (!value.isDouble() || !Double.isFinite(value.asDouble().getValue())) {
      throw new IllegalArgumentException("Expected finite milliseconds");
    }
    return new BigDecimal(value.asDouble().getValue())
        .setScale(0, RoundingMode.HALF_UP)
        .longValueExact();
  }

  /** MQL keeps the floating product from the first input in case a later operand widens it. */
  static final class Product {
    private double floating = 1;
    private long integral = 1;
    private boolean useDouble;
    private boolean hasLong;

    void multiply(BsonValue value) {
      if (!value.isNumber())
        throw new IllegalArgumentException("$multiply requires numeric operands");
      this.floating *= value.asNumber().doubleValue();
      this.useDouble |= value.isDouble();
      if (!this.useDouble) {
        this.hasLong |= value.isInt64();
        try {
          this.integral = Math.multiplyExact(this.integral, value.asNumber().longValue());
        } catch (ArithmeticException overflow) {
          this.useDouble = true;
        }
      }
    }

    BsonValue result() {
      if (this.useDouble) return new BsonDouble(this.floating);
      return !this.hasLong && this.integral == (int) this.integral
          ? new BsonInt32((int) this.integral)
          : new BsonInt64(this.integral);
    }
  }

  static BsonValue arithmetic(String op, BsonValue a, BsonValue b) {
    if (a == ComputedFields.MISSING || b == ComputedFields.MISSING || a.isNull() || b.isNull()) {
      return BsonNull.VALUE;
    }
    if (a.isDateTime() || b.isDateTime()) {
      if (op.equals("$add") && a.isDateTime() != b.isDateTime()) {
        var date = a.isDateTime() ? a : b;
        return new BsonDateTime(
            Math.addExact(date.asDateTime().getValue(), millis(a.isDateTime() ? b : a)));
      }
      if (op.equals("$subtract") && a.isDateTime()) {
        long left = a.asDateTime().getValue();
        return b.isDateTime()
            ? new BsonInt64(left - b.asDateTime().getValue())
            : new BsonDateTime(Math.subtractExact(left, millis(b)));
      }
      throw new IllegalArgumentException("Invalid date operands for " + op);
    }
    if (!a.isNumber() || !b.isNumber()) {
      throw new IllegalArgumentException(op + " requires numeric operands");
    }
    if (op.equals("$divide") && compare(b, new BsonInt32(0)) == 0) {
      throw new IllegalArgumentException("Cannot divide by zero");
    }
    if (integer(a) && integer(b) && !op.equals("$divide")) {
      long x = a.asNumber().longValue(), y = b.asNumber().longValue();
      try {
        long result =
            switch (op) {
              case "$add" -> Math.addExact(x, y);
              case "$subtract" -> Math.subtractExact(x, y);
              default -> throw new AssertionError(op);
            };
        return a.isInt32() && b.isInt32() && result == (int) result
            ? new BsonInt32((int) result)
            : new BsonInt64(result);
      } catch (ArithmeticException overflow) {
        // An overflowing int64 promotes to double.
      }
    }
    return new BsonDouble(floating(op, a.asNumber().doubleValue(), b.asNumber().doubleValue()));
  }

  private static double floating(String op, double a, double b) {
    return switch (op) {
      case "$add" -> a + b;
      case "$subtract" -> a - b;
      case "$divide" -> a / b;
      default -> throw new AssertionError(op);
    };
  }
}
