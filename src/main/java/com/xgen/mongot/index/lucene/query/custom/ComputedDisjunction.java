package com.xgen.mongot.index.lucene.query.custom;

import com.google.common.primitives.ImmutableIntArray;
import com.google.errorprone.annotations.Var;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.function.UnaryOperator;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConjunctionUtils;
import org.apache.lucene.search.DisiWrapper;
import org.apache.lucene.search.DisjunctionDISIApproximation;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.jetbrains.annotations.Nullable;

/** A threshold whose approximation can be advanced without reading any computed operand. */
public final class ComputedDisjunction extends Query {
  private static final int MAX_FILTER_DETAILS = 8;
  private final List<Query> clauses;
  // Empty for compound.should. For path alternatives, a negative index denotes grouped postings.
  private final ImmutableIntArray pathIndexes;
  private final int minimum;
  private final float tieBreaker;
  private final boolean allowIntersection;

  public ComputedDisjunction(List<Query> clauses, int minimum, float tieBreaker) {
    this(clauses, minimum, tieBreaker, false);
  }

  public ComputedDisjunction(
      List<Query> clauses, int minimum, float tieBreaker, boolean allowIntersection) {
    this(clauses, minimum, tieBreaker, allowIntersection, ImmutableIntArray.of());
  }

  public static ComputedDisjunction forPaths(List<Query> clauses, ImmutableIntArray pathIndexes) {
    if (pathIndexes.length() != clauses.size()) {
      throw new IllegalArgumentException("Expected one path index per alternative");
    }
    return new ComputedDisjunction(clauses, 1, 1f, false, pathIndexes);
  }

  private ComputedDisjunction(
      List<Query> clauses,
      int minimum,
      float tieBreaker,
      boolean allowIntersection,
      ImmutableIntArray pathIndexes) {
    this.pathIndexes = pathIndexes;
    this.allowIntersection = allowIntersection;
    if (clauses.size() > IndexSearcher.getMaxClauseCount()) {
      throw new IndexSearcher.TooManyClauses();
    }
    this.clauses = List.copyOf(clauses);
    this.minimum = Math.max(1, minimum);
    this.tieBreaker = tieBreaker;
  }

  public ComputedDisjunction mapChildren(UnaryOperator<Query> mapper) {
    return new ComputedDisjunction(
        this.clauses.stream().map(mapper).toList(),
        this.minimum,
        this.tieBreaker,
        this.allowIntersection,
        this.pathIndexes);
  }

  /** Render the same clauses and threshold in the standard query explain format. */
  public Query logicalQuery() {
    if (this.tieBreaker != 1f) {
      return new DisjunctionMaxQuery(this.clauses, this.tieBreaker);
    }
    var builder = new BooleanQuery.Builder().setMinimumNumberShouldMatch(this.minimum);
    this.clauses.forEach(clause -> builder.add(clause, BooleanClause.Occur.SHOULD));
    return builder.build();
  }

  @Override
  public Query rewrite(IndexSearcher searcher) throws IOException {
    var rewritten = new ArrayList<Query>(this.clauses.size());
    for (var clause : this.clauses) {
      rewritten.add(clause.rewrite(searcher));
    }
    return rewritten.equals(this.clauses)
        ? this
        : new ComputedDisjunction(
            rewritten, this.minimum, this.tieBreaker, this.allowIntersection, this.pathIndexes);
  }

  @Override
  public Weight createWeight(IndexSearcher searcher, ScoreMode mode, float boost)
      throws IOException {
    var weights = new ArrayList<Weight>(this.clauses.size());
    var childMode = mode.needsScores() ? ScoreMode.COMPLETE : ScoreMode.COMPLETE_NO_SCORES;
    for (var clause : this.clauses) {
      weights.add(searcher.createWeight(clause, childMode, boost));
    }
    return new Weight(this) {
      @Override
      public @Nullable ScorerSupplier scorerSupplier(LeafReaderContext leaf) throws IOException {
        record LeafClause(int ordinal, Weight weight, ScorerSupplier supplier) {}
        var suppliers = new ArrayList<LeafClause>(weights.size());
        for (int i = 0; i < weights.size(); i++) {
          var weight = weights.get(i);
          var supplier = weight.scorerSupplier(leaf);
          if (supplier != null) {
            suppliers.add(new LeafClause(i, weight, supplier));
          }
        }
        if (suppliers.size() < minimum) {
          return null;
        }
        boolean intersect = allowIntersection && suppliers.size() == minimum;
        // Intersect after child scorer selection. Lowering either the advertised cost or
        // the lead cost can switch a postings query to a broader doc-values approximation
        // and cause a computed sibling to run on a document the postings would exclude.
        return new ScorerSupplier() {
          @Override
          public Scorer get(long leadCost) throws IOException {
            var children = new ArrayList<Child>(suppliers.size());
            for (var clause : suppliers) {
              children.add(
                  new Child(clause.ordinal(), clause.weight(), clause.supplier().get(leadCost)));
            }
            return new ThresholdScorer(
                children, leadCost, minimum, tieBreaker, mode.needsScores(), intersect);
          }

          @Override
          public long cost() {
            return Math.min(
                leaf.reader().maxDoc(),
                suppliers.stream().mapToLong(c -> c.supplier().cost()).sum());
          }
        };
      }

      @Override
      public Explanation explain(LeafReaderContext leaf, int doc) throws IOException {
        var scorer = (ThresholdScorer) scorer(leaf);
        if (scorer == null
            || scorer.candidates.advance(doc) != doc
            || !scorer.confirmation.matches()) {
          return Explanation.noMatch("Fewer than " + minimum + " matching clauses");
        }
        if (!mode.needsScores()) {
          // A child explanation can evaluate a branch its filter skipped. Describe only
          // the occurrences already confirmed on this scorer, without re-entering any child.
          var details = new ArrayList<Explanation>();
          int shown = Math.min(scorer.count, MAX_FILTER_DETAILS);
          for (int i = 0; i < shown; i++) {
            details.add(Explanation.match(0f, confirmedClause(scorer.matches[i].ordinal)));
          }
          if (scorer.count > shown) {
            details.add(
                Explanation.match(0f, (scorer.count - shown) + " additional confirmed clauses"));
          }
          return Explanation.match(0f, "matched required number of optional clauses", details);
        }
        float score = scorer.score();
        var details = new ArrayList<Explanation>();
        for (int i = 0; i < scorer.count; i++) {
          details.add(scorer.matches[i].weight.explain(leaf, doc));
        }
        return Explanation.match(score, "score from matching optional clauses", details);
      }

      @Override
      public boolean isCacheable(LeafReaderContext leaf) {
        return false;
      }
    };
  }

  private String confirmedClause(int ordinal) {
    if (this.pathIndexes.isEmpty()) {
      return "confirmed should[" + ordinal + "]";
    }
    int pathIndex = this.pathIndexes.get(ordinal);
    return pathIndex < 0 ? "confirmed indexed paths" : "confirmed path[" + pathIndex + "]";
  }

  private static final class Child extends DisiWrapper {
    private final int ordinal;
    private final Weight weight;
    private int rank;

    Child(int ordinal, Weight weight, Scorer scorer) {
      super(scorer, false);
      this.ordinal = ordinal;
      this.weight = weight;
    }
  }

  /** Largest buffered occupancy whose estimated ordering work fits a scan of the leaf clauses. */
  static int positionedRankCapacity(int leafWidth) {
    @Var int low = 0;
    @Var int high = leafWidth / 2;
    while (low < high) {
      int mid = low + (high - low + 1) / 2;
      int sortLevels = Integer.SIZE - Integer.numberOfLeadingZeros(mid - 1);
      if ((long) mid * (1 + sortLevels) <= leafWidth) {
        low = mid;
      } else {
        high = mid - 1;
      }
    }
    return low;
  }

  private static final class ThresholdScorer extends Scorer {
    private final DocIdSetIterator candidates;
    private final @Nullable DisjunctionDISIApproximation union;
    private final int[] positionedRanks;
    private final boolean needsScores;
    private final TwoPhaseIterator confirmation;
    private final List<Child> clauses;
    private final float tieBreaker;
    private final Child[] matches;
    private int confirmedDoc = -1;
    private int next;
    private int count;
    private int remaining;
    private boolean sparse;

    ThresholdScorer(
        List<Child> clauses,
        long leadCost,
        int minimum,
        float tieBreaker,
        boolean needsScores,
        boolean intersect) {
      this.needsScores = needsScores;
      if (intersect) {
        this.union = null;
        this.candidates =
            clauses.size() == 1
                ? clauses.getFirst().approximation
                : ConjunctionUtils.intersectIterators(
                    clauses.stream().map(c -> c.approximation).toList());
      } else {
        this.union = new DisjunctionDISIApproximation(clauses, leadCost);
        this.candidates = this.union;
      }
      this.positionedRanks = new int[intersect ? 0 : positionedRankCapacity(clauses.size())];
      // Exact physical clauses can establish membership without evaluating a fallible branch.
      clauses.sort(Comparator.comparingDouble(w -> w.matchCost));
      for (int i = 0; i < clauses.size(); i++) {
        clauses.get(i).rank = i;
      }
      this.clauses = clauses;
      this.matches = new Child[clauses.size()];
      this.tieBreaker = tieBreaker;
      float cost = (float) clauses.stream().mapToDouble(w -> 1 + w.matchCost).sum();
      this.confirmation =
          new TwoPhaseIterator(this.candidates) {
            @Override
            public boolean matches() throws IOException {
              prepare();
              while (count < minimum) {
                if (count + remaining < minimum) {
                  return false;
                }
                confirmNext();
              }
              return true;
            }

            @Override
            public float matchCost() {
              return cost;
            }
          };
    }

    private void prepare() {
      if (docID() == this.confirmedDoc) {
        return;
      }
      this.confirmedDoc = docID();
      this.count = 0;
      this.next = 0;
      if (this.union == null) {
        this.remaining = this.clauses.size();
        return;
      }
      this.remaining = 0;
      for (var candidate = this.union.topList(); candidate != null; candidate = candidate.next) {
        if (this.remaining < this.positionedRanks.length) {
          this.positionedRanks[this.remaining] = ((Child) candidate).rank;
        }
        this.remaining++;
      }
      this.sparse = this.remaining <= this.positionedRanks.length;
    }

    private void confirmNext() throws IOException {
      @Var Child clause;
      if (this.sparse) {
        if (this.next == 0 && this.remaining > 1) {
          // A filter often needs only the cheapest positioned child.
          @Var int smallest = 0;
          for (int i = 1; i < this.remaining; i++) {
            if (this.positionedRanks[i] < this.positionedRanks[smallest]) {
              smallest = i;
            }
          }
          int first = this.positionedRanks[smallest];
          this.positionedRanks[smallest] = this.positionedRanks[0];
          this.positionedRanks[0] = first;
        } else if (this.next == 1 && this.remaining > 1) {
          // The first attempt may have failed, or scoring may resume after membership.
          Arrays.sort(this.positionedRanks, 1, 1 + this.remaining);
        }
        clause = this.clauses.get(this.positionedRanks[this.next++]);
      } else {
        do {
          clause = this.clauses.get(this.next++);
        } while (this.union != null && clause.doc != this.confirmedDoc);
      }
      this.remaining--;
      if (clause.twoPhaseView == null || clause.twoPhaseView.matches()) {
        this.matches[this.count++] = clause;
      }
    }

    @Override
    public float score() throws IOException {
      // Score-details validation can ask a FILTER scorer for its score after matches().
      if (!this.needsScores) {
        return 0f;
      }
      prepare();
      while (this.remaining > 0) {
        confirmNext();
      }
      @Var double others = 0;
      @Var float max = 0;
      for (int i = 0; i < this.count; i++) {
        float value = this.matches[i].scorer.score();
        others += Math.min(max, value);
        max = Math.max(max, value);
      }
      return (float) (max + this.tieBreaker * others);
    }

    @Override
    public int docID() {
      return this.candidates.docID();
    }

    @Override
    public TwoPhaseIterator twoPhaseIterator() {
      return this.confirmation;
    }

    @Override
    public DocIdSetIterator iterator() {
      return TwoPhaseIterator.asDocIdSetIterator(this.confirmation);
    }

    @Override
    public float getMaxScore(int upTo) {
      return Float.POSITIVE_INFINITY;
    }
  }

  @Override
  public void visit(QueryVisitor visitor) {
    var children = visitor.getSubVisitor(BooleanClause.Occur.SHOULD, this);
    this.clauses.forEach(q -> q.visit(children));
  }

  @Override
  public boolean equals(Object other) {
    return this == other;
  }

  @Override
  public int hashCode() {
    return System.identityHashCode(this);
  }

  @Override
  public String toString(String field) {
    return "should("
        + this.clauses
        + ", minimum="
        + this.minimum
        + ", tieBreaker="
        + this.tieBreaker
        + ")";
  }
}
