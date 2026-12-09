package com.xgen.mongot.index.query.aggregation;

import com.xgen.mongot.util.FieldPath;
import java.io.IOException;
import java.util.List;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonString;

/** Production leaf spec for the {@code avg} aggregation operator. */
public final class AvgAggregationSpec extends OperatorAggregationSpec {
  private final FieldPath path;

  public AvgAggregationSpec(String name, FieldPath path) {
    super(Operator.AVG, name);
    this.path = path;
  }

  public FieldPath getPath() {
    return this.path;
  }

  @Override
  public Accumulator buildAccumulator(AggregationContext context) throws IOException {
    ResolvedNumericMetricField metricField =
        context
            .getFieldResolver()
            .orElseThrow(
                () -> new IllegalStateException("Aggregation field resolver is not configured"))
            .resolveNumeric(this.path);
    return new AvgAccumulator(this.name, metricField, context);
  }

  @Override
  public void buildShardMergePipeline(ShardMergePipelineBuilder builder) {
    String sum = AvgAggregationResult.wireSumPartialName(this.name);
    String count = AvgAggregationResult.wireCountPartialName(this.name);
    builder.addMetricAccumulator(sum, new BsonDocument("$sum", new BsonString("$" + sum)));
    builder.addMetricAccumulator(count, new BsonDocument("$sum", new BsonString("$" + count)));
    var countRef = new BsonString("$$b." + count);
    var empty = new BsonDocument("$eq", new BsonArray(List.of(countRef, new BsonInt32(0))));
    var average =
        new BsonDocument("$divide", new BsonArray(List.of(new BsonString("$$b." + sum), countRef)));
    builder.addMetricProjection(
        this.name,
        new BsonDocument(
            "$cond",
            new BsonDocument("if", empty).append("then", BsonNull.VALUE).append("else", average)));
  }
}
