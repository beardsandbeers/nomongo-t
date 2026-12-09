package com.xgen.mongot.index.query.aggregation;

import com.xgen.mongot.util.Check;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** Lucene leaf accumulator for the {@code avg} aggregation operator. */
final class AvgAccumulator extends Accumulator {
  private final ResolvedNumericMetricField metricField;
  private final CompensatedSum.Buckets sums;
  private final LongArray counts;

  AvgAccumulator(String name, ResolvedNumericMetricField metricField, AggregationContext context) {
    super(name, List.of(), context);
    this.metricField = metricField;
    this.sums = new CompensatedSum.Buckets(context.getHeapAccountant()::add);
    this.counts = new LongArray(8, context.getHeapAccountant()::add);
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
        if (!values.addTo(doc, AvgAccumulator.this.sums, bucketOrd)) {
          return;
        }

        AvgAccumulator.this.counts.increment(bucketOrd, 1L);
      }
    };
  }

  @Override
  public boolean supportsStateMerge() {
    // Sums and counts add by the parent's ordinal. Same bucket, no term lookup.
    return true;
  }

  @Override
  public void mergeStateFrom(Accumulator other) {
    AvgAccumulator that = Check.instanceOf(other, AvgAccumulator.class);
    this.sums.merge(that.sums);
    this.counts.add(that.counts);
  }

  @Override
  protected List<AggregationResult> buildResults(LongArray ordsToCollect) {
    List<AggregationResult> results = new ArrayList<>();
    for (int i = 0; i < ordsToCollect.size(); i++) {
      int bucketOrd = (int) ordsToCollect.get(i);
      CompensatedSum sum = this.sums.get(bucketOrd);
      long count = bucketOrd < this.counts.size() ? this.counts.get(bucketOrd) : 0L;
      results.add(new AvgAggregationResult(this.name, sum, count));
    }
    return results;
  }
}
