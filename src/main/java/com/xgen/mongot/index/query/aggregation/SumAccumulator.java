package com.xgen.mongot.index.query.aggregation;

import com.xgen.mongot.util.Check;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** Lucene leaf accumulator for the {@code sum} aggregation operator. */
final class SumAccumulator extends Accumulator {
  private final ResolvedNumericMetricField metricField;
  private final CompensatedSum.Buckets sums;

  SumAccumulator(String name, ResolvedNumericMetricField metricField, AggregationContext context) {
    super(name, List.of(), context);
    this.metricField = metricField;
    this.sums = new CompensatedSum.Buckets(context.getHeapAccountant()::add);
    declareMetric(Optional.of(metricField.luceneFieldName()));
  }

  @Override
  public LeafBucketCollector getLeafCollector(AggregationContext context) throws IOException {
    var values = this.metricField.singleValues(context.getLeafReaderContext().reader());
    return new LeafBucketCollector() {
      @Override
      public void collect(int doc, long owningBucketOrd) throws IOException {
        maybeRecordCollectInvocation();
        if (context.isMultiValued(doc)) {
          // Ancestor group field had multiple values for this doc.
          return;
        }
        // Metric field is multi-valued or missing: only single-valued docs contribute.
        int bucketOrd = Math.toIntExact(owningBucketOrd);
        values.addTo(doc, SumAccumulator.this.sums, bucketOrd);
      }
    };
  }

  @Override
  public boolean supportsStateMerge() {
    return true;
  }

  @Override
  public void mergeStateFrom(Accumulator other) {
    this.sums.merge(Check.instanceOf(other, SumAccumulator.class).sums);
  }

  @Override
  protected List<AggregationResult> buildResults(LongArray ordsToCollect) {
    List<AggregationResult> results = new ArrayList<>();
    for (int i = 0; i < ordsToCollect.size(); i++) {
      int bucketOrd = (int) ordsToCollect.get(i);
      CompensatedSum sum = this.sums.get(bucketOrd);
      results.add(new SumAggregationResult(this.name, sum));
    }
    return results;
  }
}
