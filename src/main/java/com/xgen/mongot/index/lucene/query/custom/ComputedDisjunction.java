package com.xgen.mongot.index.lucene.query.custom;

import com.google.errorprone.annotations.Var;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.function.UnaryOperator;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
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
  private final List<Query> clauses;
  private final int minimum;
  private final float tieBreaker;

  public ComputedDisjunction(List<Query> clauses, int minimum, float tieBreaker) {
    if (clauses.size() > IndexSearcher.getMaxClauseCount()) {
      throw new IndexSearcher.TooManyClauses();
    }
    this.clauses = List.copyOf(clauses);
    this.minimum = Math.max(1, minimum);
    this.tieBreaker = tieBreaker;
  }

  public ComputedDisjunction mapChildren(UnaryOperator<Query> mapper) {
    return new ComputedDisjunction(
        this.clauses.stream().map(mapper).toList(), this.minimum, this.tieBreaker);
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
        : new ComputedDisjunction(rewritten, this.minimum, this.tieBreaker);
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
        record LeafClause(Weight weight, ScorerSupplier supplier) {}
        var suppliers = new ArrayList<LeafClause>(weights.size());
        for (var weight : weights) {
          var supplier = weight.scorerSupplier(leaf);
          if (supplier != null) {
            suppliers.add(new LeafClause(weight, supplier));
          }
        }
        if (suppliers.size() < minimum) {
          return null;
        }
        return new ScorerSupplier() {
          @Override
          public Scorer get(long leadCost) throws IOException {
            var children = new ArrayList<Child>(suppliers.size());
            for (var clause : suppliers) {
              children.add(new Child(clause.weight(), clause.supplier().get(leadCost)));
            }
            return new ThresholdScorer(children, leadCost, minimum, tieBreaker);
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

  private static final class Child extends DisiWrapper {
    private final Weight weight;

    Child(Weight weight, Scorer scorer) {
      super(scorer, false);
      this.weight = weight;
    }
  }

  private static final class ThresholdScorer extends Scorer {
    private final DisjunctionDISIApproximation candidates;
    private final TwoPhaseIterator confirmation;
    private final List<Child> clauses;
    private final float tieBreaker;
    private final Child[] matches;
    private int confirmedDoc = -1;
    private int next;
    private int count;
    private int remaining;

    ThresholdScorer(List<Child> clauses, long leadCost, int minimum, float tieBreaker) {
      this.candidates = new DisjunctionDISIApproximation(clauses, leadCost);
      // Exact physical clauses can establish membership without evaluating a fallible branch.
      clauses.sort(Comparator.comparingDouble(w -> w.matchCost));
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
      this.remaining = 0;
      for (var candidate = this.candidates.topList();
          candidate != null;
          candidate = candidate.next) {
        this.remaining++;
      }
    }

    private void confirmNext() throws IOException {
      @Var Child clause;
      do {
        clause = this.clauses.get(this.next++);
      } while (clause.doc != this.confirmedDoc);
      this.remaining--;
      if (clause.twoPhaseView == null || clause.twoPhaseView.matches()) {
        this.matches[this.count++] = clause;
      }
    }

    @Override
    public float score() throws IOException {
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
