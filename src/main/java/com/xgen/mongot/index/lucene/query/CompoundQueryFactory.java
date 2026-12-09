package com.xgen.mongot.index.lucene.query;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.lucene.query.context.QueryFactoryContext;
import com.xgen.mongot.index.lucene.query.context.SearchQueryFactoryContext;
import com.xgen.mongot.index.lucene.query.custom.ComputedDisjunction;
import com.xgen.mongot.index.lucene.query.util.DisableBulkScorerQuery;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.operators.CompoundClause;
import com.xgen.mongot.index.query.operators.CompoundOperator;
import com.xgen.mongot.index.query.operators.EmbeddedDocumentOperator;
import com.xgen.mongot.index.query.operators.HasAncestorOperator;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.scores.DismaxScore;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;

public class CompoundQueryFactory {

  private final SearchQueryFactoryContext queryFactoryContext;
  private final QueryCreator queryCreator;
  private final QueryCreator explainQueryCreator;
  private final DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry;

  CompoundQueryFactory(
      SearchQueryFactoryContext queryFactoryContext,
      QueryCreator queryCreator,
      QueryCreator explainQueryCreator,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry) {
    this.queryFactoryContext = queryFactoryContext;
    this.queryCreator = queryCreator;
    this.explainQueryCreator = explainQueryCreator;
    this.dynamicFeatureFlagRegistry = dynamicFeatureFlagRegistry;
  }

  public Query fromCompound(CompoundOperator operator, SingleQueryContext context)
      throws InvalidQueryException, IOException {
    var singleQueryContext =
        context.computed().isPresent() && operator.getOperators().limit(2).count() > 1
            ? context.withoutPredicateRewrites()
            : context;
    boolean onlyMustNot =
        operator.must().isEmpty() && operator.should().isEmpty() && operator.filter().isEmpty();
    if (onlyMustNot) {
      return selectBulkScorer(handleOnlyMustNot(operator, singleQueryContext), singleQueryContext);
    }

    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    createLuceneQueries(operator.filter(), BooleanClause.Occur.FILTER, singleQueryContext)
        .forEach(q -> builder.add(q, BooleanClause.Occur.FILTER));
    createLuceneQueries(operator.must(), BooleanClause.Occur.MUST, singleQueryContext)
        .forEach(q -> builder.add(q, BooleanClause.Occur.MUST));
    createLuceneQueries(operator.mustNot(), BooleanClause.Occur.MUST_NOT, singleQueryContext)
        .forEach(q -> builder.add(q, BooleanClause.Occur.MUST_NOT));

    // Tightening this approximation must not skip a document on which another clause
    // would have raised an evaluation error. Child predicates keep their own rewrite guard.
    boolean isolatedShould =
        context.allowsPredicateRewrite()
            && operator.must().isEmpty()
            && operator.filter().isEmpty()
            && operator.mustNot().isEmpty();
    return selectBulkScorer(
        handleShouldClause(operator, builder, singleQueryContext, isolatedShould),
        singleQueryContext);
  }

  private Query selectBulkScorer(BooleanQuery query, SingleQueryContext context) {
    // ReqExclBulkScorer probes a prohibition before it asks the required scorer for the
    // next hit. A fallible prohibition must only be confirmed on a required candidate.
    if (context.computed().isPresent()
        && query.clauses().stream()
            .anyMatch(
                c ->
                    c.isProhibited()
                        && LuceneSearchQueryFactoryDistributor.hasComputedPredicate(c.query()))) {
      return new DisableBulkScorerQuery(query);
    }
    return maybeForceDefaultBulkScorerForReqExcl(query);
  }

  /**
   * Mitigates a Lucene 10.4 {@code DenseConjunctionBulkScorer} regression on {@code +required
   * -mustNot} compounds. When {@code query} has exactly one required ({@code FILTER} or {@code
   * MUST}) clause, at least one {@code MUST_NOT} clause, and no optional clauses, Lucene's {@code
   * BooleanScorerSupplier} builds a {@code ReqExclBulkScorer} over the required clause's own {@link
   * org.apache.lucene.search.BulkScorer}. For a single dense required clause that bulk scorer is a
   * {@code DenseConjunctionBulkScorer}, whose materialize-to-bitset round trip is pure overhead (no
   * second clause to AND-intersect). Wrapping the required clause in {@link DisableBulkScorerQuery}
   * forces {@code Weight.DefaultBulkScorer}, restoring the Lucene 10.1 direct postings iteration.
   * Gated by {@link DynamicFeatureFlags#DISABLE_BULK_SCORER_QUERY_FOR_COMPOUND_REQ_EXCL}.
   *
   * <p>Compounds with two or more required clauses are left untouched: there the {@code
   * BooleanScorerSupplier} builds its own conjunction from the clauses' scorers (wrapping a leaf
   * would have no effect) and the bitset AND-intersection is a genuine optimization.
   */
  private BooleanQuery maybeForceDefaultBulkScorerForReqExcl(BooleanQuery query) {
    if (!this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
        DynamicFeatureFlags.DISABLE_BULK_SCORER_QUERY_FOR_COMPOUND_REQ_EXCL)) {
      return query;
    }
    if (query.getMinimumNumberShouldMatch() != 0) {
      return query;
    }

    @Var BooleanClause requiredClause = null;
    @Var int requiredCount = 0;
    @Var int mustNotCount = 0;
    for (BooleanClause clause : query.clauses()) {
      switch (clause.occur()) {
        case FILTER, MUST -> {
          requiredClause = clause;
          requiredCount++;
        }
        case MUST_NOT -> mustNotCount++;
        case SHOULD -> {
          // An optional clause changes scorer selection away from the ReqExcl shape.
          return query;
        }
      }
    }

    if (requiredCount != 1 || mustNotCount < 1) {
      return query;
    }

    BooleanQuery.Builder rebuilt = new BooleanQuery.Builder();
    rebuilt.setMinimumNumberShouldMatch(query.getMinimumNumberShouldMatch());
    for (BooleanClause clause : query.clauses()) {
      if (clause == requiredClause) {
        rebuilt.add(new DisableBulkScorerQuery(clause.query()), clause.occur());
      } else {
        rebuilt.add(clause);
      }
    }
    return rebuilt.build();
  }

  static BooleanQuery negate(
      List<Query> queries,
      QueryFactoryContext queryFactoryContext,
      SingleQueryContext singleQueryContext) {
    BooleanQuery.Builder builder = new BooleanQuery.Builder();

    // Match all docs so MUST_NOT has a predicate to act upon
    // Uses FILTER so we don't affect the score
    if (queryFactoryContext.isIndexWithEmbeddedFields()) {
      // If the index contains embedded documents, add a FILTER clause that matches all parent
      // embedded documents or root documents. This is independent of whether any children of this
      // compound operator are themselves embeddedDocument operators; this filter must only select
      // documents that are parents of this compound operator, and may not select unrelated
      // embedded documents that are present in the index.
      builder.add(
          EmbeddedDocumentQueryFactory.parentFilter(singleQueryContext.getEmbeddedRoot()),
          BooleanClause.Occur.FILTER);
    } else {
      // If the index does not contain any embeddedDocuments, the filter clause here may select
      // all documents; a MatchAllDocsQuery will not select unrelated embedded documents, because
      // no embedded documents are present in this index.
      builder.add(new MatchAllDocsQuery(), BooleanClause.Occur.FILTER);
    }

    queries.forEach(query -> builder.add(query, BooleanClause.Occur.MUST_NOT));

    return builder.build();
  }

  private BooleanQuery handleOnlyMustNot(
      CompoundOperator operator, SingleQueryContext singleQueryContext)
      throws InvalidQueryException, IOException {

    List<Query> queries =
        createLuceneQueries(operator.mustNot(), BooleanClause.Occur.MUST_NOT, singleQueryContext);
    return negate(queries, this.queryFactoryContext, singleQueryContext);
  }

  private BooleanQuery handleShouldClause(
      CompoundOperator operator,
      BooleanQuery.Builder builder,
      SingleQueryContext singleQueryContext,
      boolean isolatedShould)
      throws InvalidQueryException, IOException {
    CompoundClause should = operator.should();
    if (should.isPresent()) {
      builder.setMinimumNumberShouldMatch(operator.minimumShouldMatch());
    }

    List<Query> shouldQueries =
        createLuceneQueries(should, BooleanClause.Occur.SHOULD, singleQueryContext);
    if (shouldQueries.size() > 1
        && singleQueryContext.computed().isPresent()
        && shouldQueries.stream()
            .anyMatch(LuceneSearchQueryFactoryDistributor::hasComputedPredicate)) {
      // WAND may advance a confirmed child iterator during candidate lookahead. Group these
      // optional clauses before Lucene chooses a scorer, including in TOP_SCORES mode.
      boolean dismax = operator.score() instanceof DismaxScore;
      if (!dismax
          && (long) operator.filter().operators().size()
                  + operator.must().operators().size()
                  + operator.mustNot().operators().size()
                  + shouldQueries.size()
              > IndexSearcher.getMaxClauseCount()) {
        throw new IndexSearcher.TooManyClauses();
      }
      float tieBreaker = operator.score() instanceof DismaxScore(float tie) ? tie : 1f;
      builder.add(
          new ComputedDisjunction(
              shouldQueries,
              dismax ? 1 : operator.minimumShouldMatch(),
              tieBreaker,
              isolatedShould),
          BooleanClause.Occur.SHOULD);
      if (!dismax) {
        builder.setMinimumNumberShouldMatch(Math.min(1, operator.minimumShouldMatch()));
      }
    } else if (operator.score() instanceof DismaxScore(float tieBreakerScore)
        && shouldQueries.size() > 1) {
      builder.add(
          new DisjunctionMaxQuery(shouldQueries, tieBreakerScore), BooleanClause.Occur.SHOULD);
    } else {
      shouldQueries.forEach(q -> builder.add(q, BooleanClause.Occur.SHOULD));
    }

    return builder.build();
  }

  private List<Query> createLuceneQueries(
      CompoundClause clause, BooleanClause.Occur occur, SingleQueryContext singleQueryContext)
      throws InvalidQueryException, IOException {
    return switch (singleQueryContext.getQueryAssociation()) {
      case NONE -> {
        List<Query> result = new ArrayList<>(clause.operators().size());
        for (Operator operator : clause.operators()) {
          result.add(this.queryCreator.create(operator, singleQueryContext));
        }
        yield result;
      }
      case WITH_OPERATOR -> {
        List<? extends Operator> operators = clause.operators();

        List<Query> queries = new ArrayList<>(operators.size());
        for (int i = 0; i != operators.size(); i++) {
          var childOperatorPath =
              Optional.of(
                  childPath(singleQueryContext.getOperatorPath(), occur, operators.size(), i));
          queries.add(
              i,
              this.explainQueryCreator.create(
                  operators.get(i), singleQueryContext.withOperatorPath(childOperatorPath)));
        }
        yield queries;
      }
    };
  }

  // Regrouping creates internal Boolean nodes. Only authored occurrences have a user query path.
  static Map<Operator, Optional<FieldPath>> sourcePaths(
      Operator source, Map<Operator, Operator> rewrittenSources) {
    var paths = new IdentityHashMap<Operator, Optional<FieldPath>>();
    collectPaths(source, Optional.empty(), paths);
    rewrittenSources.forEach(
        (replacement, original) ->
            paths.put(replacement, paths.getOrDefault(original, Optional.empty())));
    return paths;
  }

  private static void collectPaths(
      Operator node, Optional<FieldPath> path, Map<Operator, Optional<FieldPath>> paths) {
    QueryCancellation.check();
    paths.merge(node, path, (first, another) -> first.equals(another) ? first : Optional.empty());
    if (node instanceof EmbeddedDocumentOperator embedded) {
      collectPaths(embedded.operator(), path, paths);
    } else if (node instanceof HasAncestorOperator ancestor) {
      collectPaths(ancestor.operator(), path, paths);
    } else if (node instanceof CompoundOperator c) {
      collectPaths(c.filter(), BooleanClause.Occur.FILTER, path, paths);
      collectPaths(c.must(), BooleanClause.Occur.MUST, path, paths);
      collectPaths(c.mustNot(), BooleanClause.Occur.MUST_NOT, path, paths);
      collectPaths(c.should(), BooleanClause.Occur.SHOULD, path, paths);
    }
  }

  private static void collectPaths(
      CompoundClause clause,
      BooleanClause.Occur occur,
      Optional<FieldPath> parent,
      Map<Operator, Optional<FieldPath>> paths) {
    var children = clause.operators();
    for (int i = 0; i < children.size(); i++) {
      collectPaths(
          children.get(i), Optional.of(childPath(parent, occur, children.size(), i)), paths);
    }
  }

  private static FieldPath childPath(
      Optional<FieldPath> parent, BooleanClause.Occur occur, int size, int index) {
    var name = pathComponentFor(occur);
    return parent
        .map(path -> path.newChild("compound"))
        .orElse(FieldPath.parse("compound"))
        .newChild(size == 1 ? name : name + "[" + index + "]");
  }

  private static String pathComponentFor(BooleanClause.Occur occur) {
    return switch (occur) {
      case MUST -> "must";
      case FILTER -> "filter";
      case SHOULD -> "should";
      case MUST_NOT -> "mustNot";
    };
  }
}
