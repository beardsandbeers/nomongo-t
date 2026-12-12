package com.xgen.mongot.index.query.aggregation;

import com.xgen.mongot.index.lucene.query.sort.mixed.SortUtil;
import com.xgen.mongot.index.query.sort.NullEmptySortPosition;
import com.xgen.mongot.index.query.sort.SortKeyMetadata;
import com.xgen.mongot.util.Check;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonNull;
import org.bson.BsonValue;

/**
 * Leaf result shared by the {@code first} and {@code last} aggregation operators.
 *
 * <p>The result carries the winning document alongside its value, because merging the per-slice
 * results of one shard has to re-run the comparison the accumulator did: the winner of the merged
 * bucket is the winner among the slice winners.
 *
 * <p>That merge is direction-free. Each operator collects under a sort oriented its own way -- the
 * query's sort for {@code first}, its inverse for {@code last} -- so merging is always a matter of
 * taking the top document under {@link #collectorSort}. Partitions may have collected different
 * BSON types for a key, so only the direction and numeric policy are common to them.
 *
 * <p>Merging across shards cannot work that way -- mongod does it, in MQL, with no access to
 * Lucene's comparators -- so the winner's sort key travels on the wire instead. See {@link
 * FirstLastShardMerge}.
 */
public abstract sealed class FirstLastAggregationResultBase extends MetricAggregationResult
    permits FirstAggregationResult, LastAggregationResult {

  /**
   * A bucket's winning document: the partition it came from, the document itself with the sort key
   * its collector materialized, and the value read from it.
   */
  record Candidate(int partitionId, FieldDoc doc, Optional<BsonValue> value) {}

  /**
   * The sort the winner was collected under, already oriented for this operator; empty when the
   * query had no sort and encounter order alone ordered the bucket.
   */
  private final Optional<Sort> collectorSort;

  private final Optional<Candidate> candidate;

  FirstLastAggregationResultBase(
      String name, Optional<Sort> collectorSort, Optional<Candidate> candidate) {
    super(name);
    this.collectorSort = collectorSort;
    this.candidate = candidate;
  }

  Optional<Sort> collectorSort() {
    return this.collectorSort;
  }

  Optional<Candidate> candidate() {
    return this.candidate;
  }

  @Override
  public final AggregationResult applyLimit() {
    return this;
  }

  /**
   * A bucket whose winning document has no value at the path reports {@code null}, as does a bucket
   * that collected no document at all.
   *
   * <p>Values come from stored source, so a multi-valued path yields the array as stored rather
   * than a single element or {@code null}.
   */
  @Override
  public final BsonValue toStandaloneBson() {
    return this.candidate.flatMap(Candidate::value).orElse(BsonNull.VALUE);
  }

  /** Which operator this is, and so which partial field names it writes. */
  abstract Operator operator();

  /**
   * The winning value and the sort key it won under, for {@link FirstLastShardMerge} to merge
   * across shards.
   *
   * <p>The key is emitted the query's way round, not this operator's: see {@link
   * FirstLastShardMerge}.
   */
  @Override
  public final BsonDocument toIntermediateMetricPartials() {
    // A bucket can be empty on one shard and not another: boundary grouping emits every bucket on
    // every shard, so an empty range reaches the wire with a doc count and no winner. The row still
    // has to be sent -- it carries that count -- so it announces that it holds no candidate, and
    // the merge sorts it behind the shards that do. See FirstLastShardMerge#hasValueField.
    BsonDocument partials = new BsonDocument();
    if (this.candidate.isEmpty()) {
      partials.append(FirstLastShardMerge.hasValueField(operator(), getName()), BsonBoolean.FALSE);
      return partials;
    }

    Candidate winner = this.candidate.get();
    partials.append(FirstLastShardMerge.hasValueField(operator(), getName()), BsonBoolean.TRUE);
    partials.append(
        FirstLastShardMerge.valueField(operator(), getName()),
        winner.value().orElse(BsonNull.VALUE));
    this.collectorSort.ifPresent(
        sort ->
            partials.append(
                FirstLastShardMerge.keyField(operator(), getName()), sortKey(sort, winner)));
    return partials;
  }

  /**
   * The winning document's sort key, one positional component per sort field of the query.
   *
   * <p>{@code $nullness} components are dropped, exactly as {@code LuceneSearchBatchProducer} drops
   * them from {@code $searchSortValues}: whether the query's sort was expanded with them depends on
   * the index's sort definition, which mongod does not consult when it builds the merge pipeline
   * from the query alone. Dropping them leaves the order intact, since a nullness component only
   * restates the missing-value placement its own user field already encodes.
   *
   * <p>Values are read straight off the {@link FieldDoc} the collector materialized. mongot's sort
   * comparators produce order-preserving {@link BsonValue}s for exactly this reason -- so that
   * mongod can compare two shards' keys with plain BSON ordering -- and a component that is
   * anything else means a sort no {@code first}/{@code last} query is allowed to carry.
   */
  private static BsonValue sortKey(Sort sort, Candidate winner) {
    SortField[] sortFields = sort.getSort();
    BsonDocument key = new BsonDocument();
    for (int i = 0; i < sortFields.length; i++) {
      if (SortKeyMetadata.isNullness(sortFields[i])) {
        continue;
      }
      key.append(FirstLastShardMerge.keyComponent(key.size()), component(winner, i));
    }
    return key;
  }

  private static BsonValue component(Candidate winner, int position) {
    Object value = winner.doc().fields[position];
    if (!(value instanceof BsonValue key)) {
      throw new IllegalStateException(
          "Sort key component " + position + " is not a BsonValue: " + value);
    }
    return key;
  }

  /**
   * Merges bucket winners by their materialized BSON keys.
   *
   * <p>Subclasses differ only in {@link #encounterOrder}, which settles winners that {@link
   * #collectorSort} leaves tied, and which is the whole comparison when there is no sort.
   */
  abstract static class Builder implements AggregationResultBuilder {

    private final Optional<Sort> collectorSort;
    private final List<Candidate> candidates = new ArrayList<>();

    Builder(Optional<Sort> collectorSort) {
      this.collectorSort = collectorSort;
    }

    /**
     * Orders candidates so the one this operator prefers on a tie comes first.
     *
     * <p>Needed even with no sort at all. Slice and partition winners reach the builder in fold
     * order, so "the first document" is not simply the first one added -- it has to be identified,
     * and this is the comparison that does it. Doc ids are comparable only within a partition, so
     * partition leads, mirroring the {@code (shardIndex, doc)} tiebreak {@link
     * com.xgen.mongot.index.lucene.Comparators.CustomSortComparator} uses. It runs once per bucket
     * at merge time, not per document.
     */
    protected abstract Comparator<Candidate> encounterOrder();

    /** Builds this operator's result around the merged winner. */
    protected abstract AggregationResult create(
        Optional<Sort> collectorSort, Optional<Candidate> winner);

    @Override
    public final void add(AggregationResult other) {
      Check.instanceOf(other, FirstLastAggregationResultBase.class)
          .candidate()
          .ifPresent(this.candidates::add);
    }

    @Override
    public final AggregationResult build() {
      return create(this.collectorSort, pick());
    }

    private Optional<Candidate> pick() {
      var fields = this.collectorSort.map(Sort::getSort).orElseGet(() -> new SortField[0]);
      var tie = encounterOrder();
      return this.candidates.stream()
          .min(
              (a, b) -> {
                int cmp = compareKeys(fields, a, b);
                return cmp != 0 ? cmp : tie.compare(a, b);
              });
    }

    private static int compareKeys(SortField[] fields, Candidate a, Candidate b) {
      for (int i = 0; i < fields.length; i++) {
        // A partition's typed comparator may reject a value from a different partition. As with
        // hits, the selected key encodes null placement as MinKey or MaxKey. The last collector
        // has already inverted the order and leaves its local doc-id tie-break out of this sort.
        var field = fields[i];
        int cmp =
            SortUtil.mqlMixedCompare(
                component(a, i),
                component(b, i),
                NullEmptySortPosition.LOWEST,
                SortKeyMetadata.usesExactNumericOrder(field));
        if (cmp != 0) {
          return field.getReverse() ? -cmp : cmp;
        }
      }
      return 0;
    }

    /** Partition before doc id, since doc ids are comparable only within a partition. */
    static Comparator<Candidate> ascendingEncounterOrder() {
      return Comparator.<Candidate>comparingInt(Candidate::partitionId)
          .thenComparingInt(candidate -> candidate.doc().doc);
    }
  }
}
