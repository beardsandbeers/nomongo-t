package com.xgen.mongot.index.lucene.query;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.lucene.query.custom.ComputedDisjunction;
import com.xgen.mongot.index.lucene.query.custom.WrappedQuery;
import com.xgen.mongot.index.lucene.query.util.DisableBulkScorerQuery;
import com.xgen.mongot.index.lucene.query.util.WrappedToChildBlockJoinQuery;
import com.xgen.mongot.index.lucene.query.util.WrappedToParentBlockJoinQuery;
import com.xgen.mongot.index.lucene.query.weights.WrappedExplainWeight;
import java.io.IOException;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.queries.function.FunctionScoreQuery;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;

public class ScoreDetailsWrappedQuery extends Query {
  private final Query luceneQuery;

  private final boolean computed;

  @VisibleForTesting
  public ScoreDetailsWrappedQuery(Query luceneQuery) {
    this(luceneQuery, LuceneSearchQueryFactoryDistributor.hasComputedPredicate(luceneQuery));
  }

  private ScoreDetailsWrappedQuery(Query luceneQuery, boolean computed) {
    this.luceneQuery = luceneQuery;
    this.computed = computed;
  }

  /**
   * A query that can nest other queries should be wrapped for score details if its weight's
   * explain() method calls its nested weights' explain() methods too. This is because if a nested
   * query weight's explain() method returns null, like <a
   * href=https://tinyurl.com/ucpjc93x>TermAutomatonQuery.TermAutomatonWeight's does</a>, then this
   * could cause a NullPointerException to occur if the query is not wrapped. Wrapping such queries
   * inside-out ensures that we can handle such exceptions safely like we do in {@link
   * WrappedExplainWeight#rewriteExplanation(LeafReaderContext, int)}.
   */
  public static ScoreDetailsWrappedQuery wrap(Query query) {
    return switch (query) {
      case ScoreDetailsWrappedQuery wrapped -> wrapped;
      case WrappedQuery profiled -> {
        var child = wrap(profiled.getQuery());
        yield child.computed
            ? new ScoreDetailsWrappedQuery(profiled.withQuery(child), true)
            : new ScoreDetailsWrappedQuery(profiled, false);
      }
      case ComputedDisjunction group ->
          new ScoreDetailsWrappedQuery(group.mapChildren(ScoreDetailsWrappedQuery::wrap), true);
      case BooleanQuery bool -> {
        var builder = new BooleanQuery.Builder();
        @Var boolean computed = false;
        for (var clause : bool.clauses()) {
          var child = wrap(clause.query());
          computed |= child.computed;
          builder.add(child, clause.occur());
        }
        builder.setMinimumNumberShouldMatch(bool.getMinimumNumberShouldMatch());
        yield new ScoreDetailsWrappedQuery(builder.build(), computed);
      }
      case WrappedToParentBlockJoinQuery join -> {
        var child = wrap(join.getChildQuery());
        yield new ScoreDetailsWrappedQuery(join.withWrappedChildQuery(child), child.computed);
      }
      case WrappedToChildBlockJoinQuery join -> {
        var parent = wrap(join.getParentQuery());
        yield new ScoreDetailsWrappedQuery(join.withWrappedParentQuery(parent), parent.computed);
      }
      case DisjunctionMaxQuery disjunction -> {
        var children =
            disjunction.getDisjuncts().stream().map(ScoreDetailsWrappedQuery::wrap).toList();
        yield new ScoreDetailsWrappedQuery(
            new DisjunctionMaxQuery(children, disjunction.getTieBreakerMultiplier()),
            children.stream().anyMatch(child -> child.computed));
      }
      case BoostQuery boosted -> {
        var child = wrap(boosted.getQuery());
        if (!child.computed) {
          yield new ScoreDetailsWrappedQuery(boosted, false);
        }
        // A zero boost inserts a ConstantScoreQuery on rewrite unless it sees one directly.
        // Keep that layer visible. Its operand already carries the score-details wrapper.
        Query operand =
            boosted.getBoost() == 0f && child.luceneQuery instanceof ConstantScoreQuery
                ? child.luceneQuery
                : child;
        yield new ScoreDetailsWrappedQuery(new BoostQuery(operand, boosted.getBoost()), true);
      }
      case ConstantScoreQuery constant -> {
        var child = wrap(constant.getQuery());
        yield new ScoreDetailsWrappedQuery(
            child.computed ? new ConstantScoreQuery(child) : constant, child.computed);
      }
      case FunctionScoreQuery function -> {
        var child = wrap(function.getWrappedQuery());
        yield new ScoreDetailsWrappedQuery(
            child.computed ? new FunctionScoreQuery(child, function.getSource()) : function,
            child.computed);
      }
      case DisableBulkScorerQuery disableBulkScorerQuery ->
          // Execution-only wrapper; score details / explain should match the inner query alone.
          wrap(disableBulkScorerQuery.innerQuery());
      default -> new ScoreDetailsWrappedQuery(query);
    };
  }

  @Override
  public Weight createWeight(IndexSearcher searcher, ScoreMode mode, float boost)
      throws IOException {
    return WrappedExplainWeight.create(this.luceneQuery, searcher, mode, boost, this.computed);
  }

  @Override
  public void visit(QueryVisitor visitor) {
    this.luceneQuery.visit(visitor);
  }

  /**
   * Strong references for the duration of a batch of explanations on the calling thread. Only
   * predicates still present after rewrite participate. A sort can use the same binding without any
   * of its token comparisons being needed during explanation.
   */
  public List<?> tokenWorkers() {
    if (!this.computed) {
      return List.of();
    }
    var visited = new IdentityHashMap<ComputedBinding, Set<String>>();
    var workers = new IdentityHashMap<ComputedBinding, ComputedBinding.Worker>();
    visit(
        new QueryVisitor() {
          @Override
          public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
            return this;
          }

          @Override
          public void visitLeaf(Query query) {
            if (query instanceof ComputedPredicate predicate) {
              var binding = predicate.binding();
              if (!workers.containsKey(binding)
                  && binding.usesTokens(
                      predicate.path(),
                      visited.computeIfAbsent(binding, unused -> new HashSet<>()))) {
                workers.put(binding, binding.currentWorker());
              }
            }
          }
        });
    return List.copyOf(workers.values());
  }

  @Override
  public Query rewrite(IndexSearcher reader) throws IOException {
    Query rewrittenQuery = this.luceneQuery.rewrite(reader);
    if (!Objects.equals(this.luceneQuery, rewrittenQuery)) {
      return wrap(rewrittenQuery);
    }
    return this;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ScoreDetailsWrappedQuery that)) {
      return false;
    }
    return this.luceneQuery.equals(that.luceneQuery);
  }

  @Override
  public int hashCode() {
    return Objects.hash(this.luceneQuery);
  }

  @Override
  public String toString(String field) {
    return "ScoreDetailsWrapped (" + this.luceneQuery.toString() + ")";
  }
}
