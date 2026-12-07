package com.xgen.mongot.index.lucene.query;

import com.xgen.mongot.index.lucene.query.util.WrappedToChildBlockJoinQuery;
import java.io.IOException;
import java.util.List;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.join.BitSetProducer;
import org.jetbrains.annotations.Nullable;

/**
 * Confirm the actual owner before reading computed operands or propagating its score to a child.
 */
final class ComputedParentJoin extends WrappedToChildBlockJoinQuery {
  private final BitSetProducer parents;

  private ComputedParentJoin(Query parent, BitSetProducer parents) {
    super(parent, parents);
    this.parents = parents;
  }

  static Query create(Query parent, BitSetProducer parents, SingleQueryContext context) {
    return context.computed().isPresent()
            && LuceneSearchQueryFactoryDistributor.hasComputedPredicate(parent)
        ? new ComputedParentJoin(parent, parents)
        : new WrappedToChildBlockJoinQuery(parent, parents);
  }

  @Override
  public WrappedToChildBlockJoinQuery withWrappedParentQuery(Query query) {
    return new ComputedParentJoin(query, this.parents);
  }

  @Override
  public Weight createWeight(IndexSearcher searcher, ScoreMode mode, float boost)
      throws IOException {
    var parentWeight = searcher.createWeight(getParentQuery(), mode, boost);
    return new Weight(this) {
      @Override
      public Explanation explain(LeafReaderContext leaf, int child) throws IOException {
        var boundaries = parents.getBitSet(leaf);
        if (boundaries != null) {
          int parent = boundaries.nextSetBit(child);
          var live = leaf.reader().getLiveDocs();
          if (parent != child
              && parent != DocIdSetIterator.NO_MORE_DOCS
              && (live == null || live.get(parent))) {
            var detail = parentWeight.explain(leaf, parent);
            if (detail.isMatch()) {
              return Explanation.match(
                  detail.getValue(),
                  "Score based on parent document " + (leaf.docBase + parent),
                  detail);
            }
          }
        }
        return Explanation.noMatch("No matching parent");
      }

      @Override
      public @Nullable ScorerSupplier scorerSupplier(LeafReaderContext leaf) throws IOException {
        var boundaries = parents.getBitSet(leaf);
        if (boundaries == null) return null;
        var scorer = parentWeight.scorer(leaf);
        if (scorer == null) return null;
        var confirm = scorer.twoPhaseIterator();
        var candidates = confirm == null ? scorer.iterator() : confirm.approximation();
        var live = leaf.reader().getLiveDocs();
        var children =
            new TwoPhaseIterator(DocIdSetIterator.all(leaf.reader().maxDoc())) {
              private int lastParent = -1;
              private boolean matched;

              @Override
              public boolean matches() throws IOException {
                int child = approximation().docID();
                if (child < this.lastParent) return this.matched;
                if (child == this.lastParent) return false;
                int parent = boundaries.nextSetBit(child);
                this.lastParent = parent;
                this.matched =
                    parent != child
                        && parent != DocIdSetIterator.NO_MORE_DOCS
                        && (live == null || live.get(parent))
                        && (candidates.docID() < parent
                                ? candidates.advance(parent)
                                : candidates.docID())
                            == parent
                        && (confirm == null || confirm.matches());
                return this.matched;
              }

              @Override
              public float matchCost() {
                return 10f + (confirm == null ? 0f : confirm.matchCost());
              }
            };
        if (!mode.needsScores()) {
          return new DefaultScorerSupplier(new ConstantScoreScorer(0f, mode, children));
        }
        return new DefaultScorerSupplier(
            new Scorer() {
              private final DocIdSetIterator iterator =
                  TwoPhaseIterator.asDocIdSetIterator(children);

              @Override
              public int docID() {
                return this.iterator.docID();
              }

              @Override
              public DocIdSetIterator iterator() {
                return this.iterator;
              }

              @Override
              public TwoPhaseIterator twoPhaseIterator() {
                return children;
              }

              @Override
              public float score() throws IOException {
                return scorer.score();
              }

              @Override
              public float getMaxScore(int upTo) {
                return Float.POSITIVE_INFINITY;
              }

              @Override
              public List<ChildScorable> getChildren() {
                return List.of(new ChildScorable(scorer, "BLOCK_JOIN"));
              }
            });
      }

      @Override
      public boolean isCacheable(LeafReaderContext leaf) {
        return false;
      }
    };
  }
}
