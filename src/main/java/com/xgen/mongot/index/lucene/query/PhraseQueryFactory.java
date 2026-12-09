package com.xgen.mongot.index.lucene.query;

import com.xgen.mongot.index.lucene.query.context.SearchQueryFactoryContext;
import com.xgen.mongot.index.lucene.query.util.BooleanComposer;
import com.xgen.mongot.index.lucene.query.util.SafeQueryBuilder;
import com.xgen.mongot.index.lucene.query.util.SynonymQueryUtil;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.operators.PhraseOperator;
import com.xgen.mongot.index.synonym.SynonymRegistry;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.functionalinterfaces.CheckedFunction;
import java.util.List;
import java.util.Optional;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.Query;

class PhraseQueryFactory {

  private static final int SYNONYMS_EXACT_MATCH_ADDITIONAL_BOOST_VALUE = 2;
  private final SearchQueryFactoryContext queryFactoryContext;

  PhraseQueryFactory(SearchQueryFactoryContext queryFactoryContext) {
    this.queryFactoryContext = queryFactoryContext;
  }

  Query fromPhrase(PhraseOperator operator, SingleQueryContext singleQueryContext)
      throws InvalidQueryException {
    return unscored(operator, singleQueryContext);
  }

  private Query unscored(PhraseOperator operator, SingleQueryContext singleQueryContext)
      throws InvalidQueryException {
    CheckedFunction<StringPathQuery, Optional<? extends Query>, InvalidQueryException> buildSingle;
    if (operator.synonyms().isPresent()) {
      buildSingle =
          pq ->
              singleSynonymPhraseQuery(
                  pq,
                  singleQueryContext.getEmbeddedRoot(),
                  operator.slop(),
                  operator.synonyms().get(),
                  singleQueryContext.synonyms);
    } else {
      buildSingle =
          pq -> singlePhraseQuery(pq, singleQueryContext.getEmbeddedRoot(), operator.slop());
    }
    return BooleanComposer.StreamUtils.from(
            StringPathQuery.resolveAndProduct(
                singleQueryContext, operator.paths(), operator.query()))
        .mapOptionalChecked(
            pq -> {
              var query = buildSingle.apply(pq);
              if (query.isEmpty()) {
                return Optional.empty();
              }
              boolean positions = SafeQueryBuilder.containsPhraseQuery(query.map(value -> value));
              var root = singleQueryContext.getEmbeddedRoot();
              if (this.queryFactoryContext
                  .stringFields(pq.getPath(), root, positions)
                  .equals(List.of(pq.fieldName(root)))) {
                return query;
              }
              return Optional.of(
                  pq.acrossFields(
                      this.queryFactoryContext,
                      root,
                      positions,
                      variant -> buildSingle.apply(variant).orElseThrow()));
            },
            BooleanClause.Occur.SHOULD);
  }

  private Optional<Query> singlePhraseQuery(
      StringPathQuery pq, Optional<FieldPath> embeddedRoot, int slop) throws InvalidQueryException {
    SafeQueryBuilder queryBuilder =
        this.queryFactoryContext.safeQueryBuilder(pq.getPath(), embeddedRoot);
    return validateFieldIndexedWithPositionInfoForPhraseQuery(
        pq,
        embeddedRoot,
        queryBuilder.createPhraseQuery(pq.fieldName(embeddedRoot), pq.getQuery(), slop));
  }

  private Optional<Query> singleSynonymPhraseQuery(
      StringPathQuery pq,
      Optional<FieldPath> embeddedRoot,
      int slop,
      String synonymMappingName,
      Optional<SynonymRegistry.Lookup> lookup)
      throws InvalidQueryException {
    SafeQueryBuilder synonymQueryBuilder =
        this.queryFactoryContext.synonymQueryBuilder(
            pq.getPath(), embeddedRoot, synonymMappingName, lookup);

    Optional<Query> synonymQuery =
        synonymQueryBuilder.createPhraseQuery(pq.fieldName(embeddedRoot), pq.getQuery(), slop);

    if (synonymQuery.isPresent()) {
      SafeQueryBuilder originalQueryBuilder =
          this.queryFactoryContext.safeQueryBuilder(pq.getPath(), embeddedRoot);
      Optional<Query> originalPhraseQuery =
          originalQueryBuilder.createPhraseQuery(pq.fieldName(embeddedRoot), pq.getQuery(), slop);

      // query over original term should always be present if synonyms query is present
      return validateFieldIndexedWithPositionInfoForPhraseQuery(
          pq,
          embeddedRoot,
          Optional.of(
              // boost "exact match" (docs that would've matched without synonyms) above synonym
              // matches. See exact details of boost in
              // SynonymQueryUtil::boostExactMatchSynonymQuery
              SynonymQueryUtil.boostExactMatchSynonymQuery(
                  synonymQuery.get(),
                  Check.isPresent(originalPhraseQuery, "originalPhraseQuery"),
                  SYNONYMS_EXACT_MATCH_ADDITIONAL_BOOST_VALUE)));
    }
    return Optional.empty();
  }

  /**
   * If the underlying query outputted by {@link org.apache.lucene.util.QueryBuilder} contains a
   * {@link org.apache.lucene.search.PhraseQuery}, ensure that the queried path is indexed with
   * position information
   */
  private Optional<Query> validateFieldIndexedWithPositionInfoForPhraseQuery(
      StringPathQuery pq, Optional<FieldPath> embeddedRoot, Optional<Query> query)
      throws InvalidQueryException {
    if (SafeQueryBuilder.containsPhraseQuery(query)) {
      this.queryFactoryContext
          .getQueryTimeMappingChecks()
          .validateStringFieldIsIndexedWithPositionInfo(
              pq.getPath(),
              embeddedRoot,
              String.format(
                  "field %s not indexed as string with indexOptions=offset or "
                      + "indexOptions=positions, which is required for phrase operator "
                      + "queries",
                  pq.getPath()));
    }
    return query;
  }
}
