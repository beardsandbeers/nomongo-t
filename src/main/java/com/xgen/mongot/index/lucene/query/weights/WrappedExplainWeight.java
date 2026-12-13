package com.xgen.mongot.index.lucene.query.weights;

import com.google.common.annotations.VisibleForTesting;
import com.xgen.mongot.index.lucene.query.util.WrappedToParentBlockJoinQuery;
import java.io.IOException;
import java.util.Optional;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.queries.function.FunctionScoreQuery;
import org.apache.lucene.sandbox.search.TermAutomatonQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PhraseWeight;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.jetbrains.annotations.Nullable;

/**
 * {@link WrappedExplainWeight} wraps a {@link Weight} to produce score details. It performs the
 * following:
 *
 * <ul>
 *   <li>Provides a default placeholder {@link Explanation} for weights that do not have {@link
 *       Weight#explain(LeafReaderContext, int)} implemented, or return null in their implementation
 *       (for example, see {@link TermAutomatonQuery.TermAutomatonWeight#explain(LeafReaderContext,
 *       int)}, which is used for score details on synonym queries.)
 *   <li>Validates the score of the generated {@link Explanation}.
 *   <li>Allows subclasses to customize the generated {@link Explanation}'s description.
 * </ul>
 */
public class WrappedExplainWeight extends Weight {
  private final Weight weight;
  private final boolean confirmTarget;

  WrappedExplainWeight(Weight weight) {
    this(weight, false);
  }

  WrappedExplainWeight(Weight weight, boolean confirmTarget) {
    super(weight.getQuery());
    this.confirmTarget = confirmTarget;
    this.weight = weight;
  }

  public static WrappedExplainWeight create(
      Query query, IndexSearcher searcher, ScoreMode mode, float boost) throws IOException {
    return create(query, searcher, mode, boost, false);
  }

  public static WrappedExplainWeight create(
      Query query, IndexSearcher searcher, ScoreMode mode, float boost, boolean confirmTarget)
      throws IOException {
    try {
      return wrapWeight(searcher, query.createWeight(searcher, mode, boost), query, confirmTarget);
    } catch (IOException | UnsupportedOperationException e) {
      // used if Query#createWeight is not implemented
      return new WrappedExplainWeight(new EmptyWeight(query));
    }
  }

  private static WrappedExplainWeight wrapWeight(
      IndexSearcher searcher, Weight weight, Query luceneQuery, boolean confirmTarget) {
    if (luceneQuery instanceof TermQuery) {
      return new SafeTermWeight(weight, searcher.getSimilarity());
    } else if (luceneQuery instanceof WrappedToParentBlockJoinQuery) {
      return new SafeBlockJoinWeight(weight, confirmTarget);
    } else if (luceneQuery instanceof BoostQuery) {
      return wrapWeight(searcher, weight, ((BoostQuery) luceneQuery).getQuery(), confirmTarget);
    } else if (luceneQuery instanceof ConstantScoreQuery) {
      return wrapWeight(
          searcher, weight, ((ConstantScoreQuery) luceneQuery).getQuery(), confirmTarget);
    } else if (luceneQuery instanceof FunctionScoreQuery) {
      return wrapWeight(
          searcher, weight, ((FunctionScoreQuery) luceneQuery).getWrappedQuery(), confirmTarget);
    } else if (weight instanceof PhraseWeight) {
      return new SafePhraseWeight((PhraseWeight) weight, searcher.getSimilarity());
    }
    return new WrappedExplainWeight(weight, confirmTarget);
  }

  @Override
  public Explanation explain(LeafReaderContext context, int doc) throws IOException {
    if (this.confirmTarget) {
      // A native block join can seek into the next parent when explaining a miss.
      // Confirm this document before asking it to explain the parent or any of its children.
      // Let I/O failures reach the score manager. Treating a failed computed clause as a
      // miss can silently drop its contribution from a parent explanation.
      var target = scorerOnDoc(context, doc);
      if (target == null) return Explanation.noMatch(this.parentQuery.toString());
      return checkedExplanation(rewriteExplanation(context, doc), target);
    }
    try {
      return checkedExplanation(rewriteExplanation(context, doc), scorerOnDoc(context, doc));
    } catch (IOException ignored) {
      return Explanation.noMatch(
          String.format("Could not generate explanation on query %s", this.parentQuery.toString()));
    }
  }

  /**
   * If a generated {@link Explanation} exists, rewrite its description if a subclass has overridden
   * the appropriate rewrite helper method.
   */
  @VisibleForTesting
  Optional<Explanation> rewriteExplanation(LeafReaderContext context, int doc) throws IOException {
    Optional<Explanation> innerExplanation = Optional.ofNullable(this.weight.explain(context, doc));
    // Some weights may return null in their document explain implementation
    if (innerExplanation.isEmpty()) {
      return innerExplanation;
    }

    Explanation explanation = innerExplanation.get();
    if (explanation.isMatch()) {
      return matchRewrite()
          .map(description -> changeExplanationDescription(explanation, description))
          .or(() -> innerExplanation);
    }
    return noMatchRewrite()
        .map(description -> changeExplanationDescription(explanation, description))
        .or(() -> innerExplanation);
  }

  private @Nullable Scorer scorerOnDoc(LeafReaderContext context, int doc) throws IOException {
    var scorer = scorer(context);
    if (scorer == null) return null;
    var confirm = scorer.twoPhaseIterator();
    var approximation = confirm == null ? scorer.iterator() : confirm.approximation();
    return approximation.advance(doc) == doc && (confirm == null || confirm.matches())
        ? scorer
        : null;
  }

  private Explanation checkedExplanation(Optional<Explanation> explanation, @Nullable Scorer target)
      throws IOException {
    if (target == null) {
      return explanation.orElseGet(() -> Explanation.noMatch(this.parentQuery.toString()));
    }
    float score = target.score();
    if (explanation.isEmpty()) return Explanation.match(score, this.parentQuery.toString());
    if (Float.compare(score, explanation.get().getValue().floatValue()) != 0) {
      return Explanation.match(score, this.parentQuery.getClass().getSimpleName());
    }
    return explanation.get();
  }

  private static Explanation changeExplanationDescription(
      Explanation explanation, String description) {
    if (explanation.isMatch()) {
      return Explanation.match(explanation.getValue(), description, explanation.getDetails());
    }
    return Explanation.noMatch(description, explanation.getDetails());
  }

  Optional<String> matchRewrite() {
    return Optional.empty();
  }

  Optional<String> noMatchRewrite() {
    return Optional.empty();
  }

  @Override
  @Nullable
  public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
    return this.weight.scorerSupplier(context);
  }

  @Override
  public boolean isCacheable(LeafReaderContext ctx) {
    return this.weight.isCacheable(ctx);
  }
}
