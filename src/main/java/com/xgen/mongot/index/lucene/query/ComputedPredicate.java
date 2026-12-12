package com.xgen.mongot.index.lucene.query;

import com.xgen.mongot.index.query.ComputedNumbers;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.operators.bound.RangeBound;
import com.xgen.mongot.index.query.operators.value.Value;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.ConjunctionUtils;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.bson.BsonValue;
import org.jetbrains.annotations.Nullable;

/** Confirms an expression over the same live, scope-eligible candidates as an ordinary clause. */
final class ComputedPredicate extends Query {
  private final ComputedBinding fields;
  private final ComputedBinding.BoundField field;
  private final Query scope;
  private final boolean allowRewrite;
  private final Predicate<BsonValue> predicate;

  ComputedBinding binding() {
    return this.fields;
  }

  String path() {
    return this.field.name();
  }

  ComputedPredicate(
      ComputedBinding fields, String path, Query scope, Predicate<BsonValue> predicate) {
    this(fields, path, scope, predicate, true);
  }

  ComputedPredicate(
      ComputedBinding fields,
      String path,
      Query scope,
      Predicate<BsonValue> predicate,
      boolean allowRewrite) {
    this.allowRewrite = allowRewrite;
    this.fields = fields;
    this.field = fields.resolve(path);
    this.scope = scope;
    this.predicate = predicate;
  }

  static Predicate<BsonValue> equality(List<? extends Value> values) throws InvalidQueryException {
    var keys = new ArrayList<BsonValue>(values.size());
    for (var value : values) {
      var key = value.toBson();
      InvalidQueryException.validate(
          key.isNumber() || key.isDateTime() || key.isNull() || key.isBoolean(),
          "Incompatible value for computed equality");
      keys.add(key);
    }
    if (keys.size() == 1) {
      var key = keys.getFirst();
      return v -> sameType(v, key) && ComputedNumbers.compare(v, key) == 0;
    }
    keys.sort(ComputedNumbers::compare);
    return v -> Collections.binarySearch(keys, v, ComputedNumbers::compare) >= 0;
  }

  private static boolean sameType(BsonValue a, BsonValue b) {
    return a.getBsonType() == b.getBsonType() || (a.isNumber() && b.isNumber());
  }

  static Predicate<BsonValue> range(RangeBound<?> bounds) throws InvalidQueryException {
    var lower = bounds.getLower().map(p -> p.toBson()).orElse(null);
    var upper = bounds.getUpper().map(p -> p.toBson()).orElse(null);
    var type = lower == null ? Objects.requireNonNull(upper) : lower;
    InvalidQueryException.validate(
        type.isNumber() || type.isDateTime(), "Computed range requires numeric or date bounds");
    if (type.isDateTime()) {
      long lo = lower == null ? Long.MIN_VALUE : lower.asDateTime().getValue();
      long hi = upper == null ? Long.MAX_VALUE : upper.asDateTime().getValue();
      return new DateRange(
          lo,
          lower == null || bounds.lowerInclusive(),
          hi,
          upper == null || bounds.upperInclusive());
    }
    return v ->
        v != null
            && sameType(v, type)
            && (lower == null
                || ComputedNumbers.compare(v, lower) >= (bounds.lowerInclusive() ? 0 : 1))
            && (upper == null
                || ComputedNumbers.compare(v, upper) <= (bounds.upperInclusive() ? 0 : -1));
  }

  private record DateRange(long lower, boolean inclusiveLower, long upper, boolean inclusiveUpper)
      implements Predicate<BsonValue> {
    boolean contains(long value) {
      return (inclusiveLower ? value >= lower : value > lower)
          && (inclusiveUpper ? value <= upper : value < upper);
    }

    @Override
    public boolean test(BsonValue value) {
      return value.isDateTime() && contains(value.asDateTime().getValue());
    }
  }

  @Override
  public Query rewrite(IndexSearcher searcher) throws IOException {
    if (!this.allowRewrite) return this;
    var constant = this.fields.folded(this.field, false);
    if (constant.isPresent()) {
      this.fields.recordRewrite(false);
      // Preserve the single score contribution even when the scope uses scored postings.
      return this.predicate.test(constant.get())
          ? new ConstantScoreQuery(this.scope)
          : new MatchNoDocsQuery("constant computed predicate");
    }
    return super.rewrite(searcher);
  }

  @Override
  public Weight createWeight(IndexSearcher searcher, ScoreMode mode, float boost)
      throws IOException {
    Weight eligible =
        searcher.createWeight(searcher.rewrite(this.scope), ScoreMode.COMPLETE_NO_SCORES, 1f);
    return new ConstantScoreWeight(this, boost) {
      @Override
      public @Nullable ScorerSupplier scorerSupplier(LeafReaderContext leaf) throws IOException {
        var candidates = eligible.scorerSupplier(leaf);
        if (candidates == null) {
          return null;
        }
        var dictionary =
            ComputedPredicate.this.allowRewrite
                ? ComputedPredicate.this.fields.dictionaryFilter(
                    ComputedPredicate.this.field, leaf, ComputedPredicate.this.predicate)
                : Optional.<Query>empty();
        if (dictionary.isPresent()) {
          Query selected = dictionary.get();
          ComputedPredicate.this.fields.recordRewrite(selected instanceof MatchNoDocsQuery);
          if (selected instanceof MatchNoDocsQuery) {
            return null;
          }
          if (selected instanceof MatchAllDocsQuery) {
            return constantIntersection(candidates, null, score(), mode);
          }
          // The selected terms belong only to this reader. The scope weight keeps its
          // original leaf ordinal and any request-local profiling state.
          var local = new IndexSearcher(leaf.reader());
          local.setQueryCache(null);
          var terms =
              local
                  .createWeight(local.rewrite(selected), ScoreMode.COMPLETE_NO_SCORES, 1f)
                  .scorerSupplier(local.getIndexReader().leaves().getFirst());
          return terms == null ? null : constantIntersection(candidates, terms, score(), mode);
        }
        var leafValue =
            ComputedPredicate.this.allowRewrite && ComputedPredicate.this.fields.hasNoSource(leaf)
                ? ComputedPredicate.this.fields.folded(ComputedPredicate.this.field, true)
                : Optional.<BsonValue>empty();
        if (leafValue.isPresent()) {
          boolean matches = ComputedPredicate.this.predicate.test(leafValue.get());
          ComputedPredicate.this.fields.recordRewrite(!matches);
          if (!matches) {
            return null;
          }
        }
        return new ScorerSupplier() {
          @Override
          public long cost() {
            return candidates.cost();
          }

          @Override
          public Scorer get(long leadCost) throws IOException {
            var iterator = candidates.get(leadCost).iterator();
            if (leafValue.isPresent()) {
              return new ConstantScoreScorer(score(), mode, iterator);
            }
            var values = ComputedPredicate.this.fields.values(ComputedPredicate.this.field, leaf);
            var dates =
                ComputedPredicate.this.predicate instanceof DateRange
                    ? ComputedBinding.dateValues(values, leaf.reader().maxDoc())
                    : null;
            var live = leaf.reader().getLiveDocs();
            var confirmation =
                new TwoPhaseIterator(iterator) {
                  @Override
                  public boolean matches() throws IOException {
                    int doc = approximation().docID();
                    if (live != null && !live.get(doc)) {
                      return false;
                    }
                    if (ComputedPredicate.this.predicate instanceof DateRange range
                        && dates != null) {
                      return dates.advanceExact(doc) && range.contains(dates.longValue());
                    }
                    return ComputedPredicate.this.predicate.test(values.get(doc));
                  }

                  @Override
                  public float matchCost() {
                    return 200f + ComputedPredicate.this.field.cost();
                  }
                };
            return new ConstantScoreScorer(score(), mode, confirmation);
          }
        };
      }

      @Override
      public boolean isCacheable(LeafReaderContext leaf) {
        return false;
      }
    };
  }

  private static ScorerSupplier constantIntersection(
      ScorerSupplier eligible, @Nullable ScorerSupplier selected, float score, ScoreMode mode) {
    return new ScorerSupplier() {
      @Override
      public long cost() {
        return selected == null ? eligible.cost() : Math.min(eligible.cost(), selected.cost());
      }

      @Override
      public Scorer get(long leadCost) throws IOException {
        var scope = eligible.get(leadCost);
        if (selected == null) {
          var twoPhase = scope.twoPhaseIterator();
          return twoPhase == null
              ? new ConstantScoreScorer(score, mode, scope.iterator())
              : new ConstantScoreScorer(score, mode, twoPhase);
        }
        var intersection =
            ConjunctionUtils.intersectScorers(List.of(scope, selected.get(leadCost)));
        var twoPhase = TwoPhaseIterator.unwrap(intersection);
        return twoPhase == null
            ? new ConstantScoreScorer(score, mode, intersection)
            : new ConstantScoreScorer(score, mode, twoPhase);
      }
    };
  }

  @Override
  public void visit(QueryVisitor visitor) {
    visitor.visitLeaf(this);
  }

  @Override
  public String toString(String field) {
    return "computed(" + path() + ")";
  }

  @Override
  public boolean equals(Object other) {
    return this == other;
  }

  @Override
  public int hashCode() {
    return System.identityHashCode(this);
  }
}
