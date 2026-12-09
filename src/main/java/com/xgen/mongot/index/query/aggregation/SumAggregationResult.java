package com.xgen.mongot.index.query.aggregation;

import com.xgen.mongot.util.Check;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonValue;

/** Production leaf result for the {@code sum} aggregation operator. */
public final class SumAggregationResult extends MetricAggregationResult {
  private static final String SUM_PREFIX = "sum_";

  static String wirePartialName(String name) {
    return SUM_PREFIX + name;
  }

  private final CompensatedSum value;

  public SumAggregationResult(String name, double value) {
    this(name, new CompensatedSum(value, 0.0));
  }

  SumAggregationResult(String name, CompensatedSum value) {
    super(name);
    this.value = value;
  }

  public double getValue() {
    return this.value.high();
  }

  @Override
  public AggregationResultBuilder toBuilder() {
    return new Builder(getName());
  }

  @Override
  public AggregationResult applyLimit() {
    return this;
  }

  @Override
  public BsonValue toStandaloneBson() {
    return new BsonDouble(this.value.high());
  }

  @Override
  public BsonDocument toIntermediateMetricPartials() {
    return new BsonDocument(wirePartialName(getName()), new BsonDouble(this.value.high()));
  }

  @Override
  void appendSumResidual(BsonDocument partials) {
    if (this.value.low() != 0.0) {
      partials.append(wirePartialName(getName()), new BsonDouble(this.value.low()));
    }
  }

  private static final class Builder implements AggregationResultBuilder {
    private final String name;
    private CompensatedSum sum = CompensatedSum.ZERO;

    Builder(String name) {
      this.name = name;
    }

    @Override
    public void add(AggregationResult other) {
      this.sum = this.sum.add(Check.instanceOf(other, SumAggregationResult.class).value);
    }

    @Override
    public AggregationResult build() {
      return new SumAggregationResult(this.name, this.sum);
    }
  }
}
