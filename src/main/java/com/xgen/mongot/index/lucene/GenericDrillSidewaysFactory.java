package com.xgen.mongot.index.lucene;

import com.google.common.collect.Maps;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.ReturnScope;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.util.CollectionUtils;
import com.xgen.mongot.util.FieldPath;
import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.lucene.facet.FacetsConfig;
import org.apache.lucene.search.Query;

class GenericDrillSidewaysFactory {

  record FacetQuery(MongotDrillSideways facets, Supplier<Query> membership) {
    FacetQuery(MongotDrillSideways facets, Query predicate) {
      this(facets, () -> predicate);
    }

    Query predicate() {
      return this.membership.get();
    }
  }

  /**
   * Each named facet asks for its predicate once per search. Share a projection between those
   * requests and release it after the last alias obtains it, including under concurrent counting.
   */
  static Supplier<Query> forAliases(int aliases, Supplier<Query> build) {
    if (aliases == 1) {
      return build;
    }
    return new Supplier<>() {
      private int remaining;
      private Optional<Query> cached = Optional.empty();

      @Override
      public synchronized Query get() {
        var query = this.cached.orElseGet(build);
        if (this.remaining == 0) {
          this.remaining = aliases;
          this.cached = Optional.of(query);
        }
        if (--this.remaining == 0) {
          this.cached = Optional.empty();
        }
        return query;
      }
    };
  }

  static Map<String, FacetQuery> from(
      Map<String, Query> facetToOperatorQueries,
      FacetCollector collector,
      LuceneIndexSearcher searcher,
      LuceneFacetContext facetContext,
      Optional<ReturnScope> returnScope)
      throws IOException, InvalidQueryException {

    return fromPredicates(
        Maps.transformValues(facetToOperatorQueries, query -> () -> query),
        collector,
        searcher,
        facetContext,
        returnScope);
  }

  static Map<String, FacetQuery> fromPredicates(
      Map<String, Supplier<Query>> facetToOperatorQueries,
      FacetCollector collector,
      LuceneIndexSearcher searcher,
      LuceneFacetContext facetContext,
      Optional<ReturnScope> returnScope) {
    MongotDrillSideways genericDrillSideways =
        getDrillSideways(collector, searcher, facetContext, returnScope.map(ReturnScope::path));
    return CollectionUtils.newMapFromKeys(
        facetToOperatorQueries,
        (facetName, operatorQuery) -> new FacetQuery(genericDrillSideways, operatorQuery));
  }

  private static MongotDrillSideways getDrillSideways(
      FacetCollector collector,
      LuceneIndexSearcher searcher,
      LuceneFacetContext facetContext,
      Optional<FieldPath> returnScope) {

    return new MongotDrillSideways(
        searcher,
        new FacetsConfig(),
        collector,
        facetContext,
        returnScope,
        searcher.getFacetsState(),
        searcher.getTokenFacetsStateCache(),
        Optional.empty());
  }
}
