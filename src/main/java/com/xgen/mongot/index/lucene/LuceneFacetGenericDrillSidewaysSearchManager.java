package com.xgen.mongot.index.lucene;

import com.xgen.mongot.index.lucene.GenericDrillSidewaysFactory.FacetQuery;
import com.xgen.mongot.index.lucene.explain.ProfilingIndexSearcher;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.sort.SequenceToken;
import com.xgen.mongot.util.CheckedExceptionUtils;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.mongot.util.concurrent.NamedExecutorService;
import com.xgen.mongot.util.concurrent.WorkSharingExecutor;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Function;
import org.apache.lucene.facet.DrillSideways.DrillSidewaysResult;
import org.apache.lucene.facet.FacetsCollectorManager;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.TopDocs;

/**
 * The LuceneFacetGenericDrillSidewaysSearchManager is used to manage the execution of a single
 * lucene search of a generic drill sideways faceted search. It collects the projected query for
 * each facet independently. It is used by the {@link LuceneSearchIndexReader} to run an initial
 * search and generate info necessary to initialize a batch producer with the search results, and
 * either to build full {@link com.xgen.mongot.index.MetaResults} or initialize a {@link
 * LuceneFacetCollectorMetaBatchProducer} to produce intermediate meta buckets.
 */
class LuceneFacetGenericDrillSidewaysSearchManager
    extends AbstractLuceneSearchManager<
        LuceneFacetGenericDrillSidewaysSearchManager
            .GenericDrillSidewaysResultFacetCollectorQueryInfo> {

  public static class GenericDrillSidewaysResultFacetCollectorQueryInfo extends QueryInfo {

    public final Map<String, DrillSidewaysResult> facetResults;

    public GenericDrillSidewaysResultFacetCollectorQueryInfo(
        TopDocs topDocs, Map<String, DrillSidewaysResult> facetResults, boolean luceneExhausted) {
      super(topDocs, luceneExhausted);
      this.facetResults = facetResults;
    }
  }

  private final Map<String, FacetQuery> facetToDrillSidewaysFacetQueries;

  /**
   * Executor for running generic drill sideways concurrently. The presence of this optional
   * indicates that concurrency is enabled and this should be used.
   */
  private final Optional<NamedExecutorService> drillSidewaysConcurrentFacetExecutor;

  public LuceneFacetGenericDrillSidewaysSearchManager(
      Query luceneQuery,
      Map<String, FacetQuery> facetToDrillSidewaysFacetQueries,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      Optional<NamedExecutorService> drillSidewaysConcurrentFacetExecutor) {
    super(luceneQuery, luceneSort, searchAfter);
    this.facetToDrillSidewaysFacetQueries = facetToDrillSidewaysFacetQueries;
    this.drillSidewaysConcurrentFacetExecutor = drillSidewaysConcurrentFacetExecutor;
  }

  @Override
  public GenericDrillSidewaysResultFacetCollectorQueryInfo initialSearch(
      LuceneIndexSearcherReference searcherReference, int batchSize)
      throws IOException, InvalidQueryException {

    QueryCancellation.check();
    LuceneIndexSearcher searcher = searcherReference.getIndexSearcher();

    var readerLimit = Math.max(1, searcher.getIndexReader().maxDoc());
    var searchLimit = Math.min(readerLimit, batchSize);

    var searchCollectorManager = createCollectorManager(searchLimit, Integer.MAX_VALUE);
    var topDocs = searcher.search(this.getLuceneQuery(), searchCollectorManager);

    Map<String, DrillSidewaysResult> facetDrillSidewaysResults;
    // A profiling searcher owns one current top-level execution context.
    if (this.drillSidewaysConcurrentFacetExecutor.isPresent()
        && !(searcher instanceof ProfilingIndexSearcher)) {
      facetDrillSidewaysResults = executeDrillSidewaysConcurrently(searcher);
    } else {
      facetDrillSidewaysResults = executeDrillSidewaysSequentially(searcher);
    }

    maybePopulateScores(searcher, topDocs.scoreDocs);
    return new GenericDrillSidewaysResultFacetCollectorQueryInfo(
        topDocs, facetDrillSidewaysResults, topDocs.scoreDocs.length < batchSize);
  }

  private Map<String, DrillSidewaysResult> executeDrillSidewaysSequentially(
      LuceneIndexSearcher searcher) throws IOException, InvalidQueryException {
    Map<String, DrillSidewaysResult> facetDrillSidewaysResults = new HashMap<>();
    for (Map.Entry<String, FacetQuery> entry : this.facetToDrillSidewaysFacetQueries.entrySet()) {
      QueryCancellation.check();
      executeDrillSidewaysAndAddResult(searcher, entry, facetDrillSidewaysResults);
    }
    return facetDrillSidewaysResults;
  }

  private Map<String, DrillSidewaysResult> executeDrillSidewaysConcurrently(
      LuceneIndexSearcher searcher) throws IOException, InvalidQueryException {

    Map<String, DrillSidewaysResult> facetDrillSidewaysResults = new ConcurrentHashMap<>();

    var executor = new WorkSharingExecutor(this.drillSidewaysConcurrentFacetExecutor.orElseThrow());
    try (var unused = executor.openScope()) {
      List<Future<Void>> drillSidewaysFacetExecutionResults =
          this.facetToDrillSidewaysFacetQueries.entrySet().stream()
              .map(
                  (Function<Map.Entry<String, FacetQuery>, Future<Void>>)
                      entry ->
                          executor.submit(
                              () -> {
                                executeDrillSidewaysAndAddResult(
                                    searcher, entry, facetDrillSidewaysResults);
                                return null;
                              }))
              .toList();

      for (Future<Void> result : drillSidewaysFacetExecutionResults) {
        try {
          result.get();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new CompletionException(e);
        } catch (ExecutionException e) {
          if (e.getCause() instanceof ComputedFields.EvaluationException failure) {
            throw failure;
          }
          CheckedExceptionUtils.propagateUnwrappedIfTypeElseRuntime(
              e, InvalidQueryException.class, IOException.class);
        }
      }
    }
    return facetDrillSidewaysResults;
  }

  private static void executeDrillSidewaysAndAddResult(
      LuceneIndexSearcher searcher,
      Map.Entry<String, FacetQuery> entry,
      Map<String, DrillSidewaysResult> facetDrillSidewaysResults)
      throws IOException, InvalidQueryException {
    var facet = entry.getValue();
    // The predicate already excludes this dimension. A regular facet collector also accepts
    // the bounded score windows Lucene uses to check the request deadline.
    var matches = searcher.search(facet.predicate(), new FacetsCollectorManager());
    facetDrillSidewaysResults.put(
        entry.getKey(), facet.facets().facetResult(entry.getKey(), matches));
  }
}
