package com.xgen.mongot.index.lucene;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.flogger.FluentLogger;
import com.mongodb.lang.Nullable;
import com.xgen.mongot.index.definition.FacetableStringFieldDefinition;
import com.xgen.mongot.index.definition.FieldTypeDefinition;
import com.xgen.mongot.index.lucene.facet.TokenFacetsStateCache;
import com.xgen.mongot.index.lucene.facet.TokenSsdvFacetState;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.index.query.collectors.FacetDefinition;
import com.xgen.mongot.util.CheckedExceptionUtils;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.concurrent.NamedExecutorService;
import com.xgen.mongot.util.concurrent.WorkSharingExecutor;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.facet.DrillDownQuery;
import org.apache.lucene.facet.DrillSideways;
import org.apache.lucene.facet.Facets;
import org.apache.lucene.facet.FacetsCollector;
import org.apache.lucene.facet.FacetsConfig;
import org.apache.lucene.facet.MultiFacets;
import org.apache.lucene.facet.sortedset.SortedSetDocValuesFacetCounts;
import org.apache.lucene.facet.sortedset.SortedSetDocValuesReaderState;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.IndexSearcher;

public class MongotDrillSideways extends DrillSideways {
  private static final FluentLogger FLOGGER = FluentLogger.forEnclosingClass();

  private final Optional<WorkSharingExecutor> workSharingExecutor;
  private final FacetCollector collector;
  private final LuceneFacetContext facetContext;
  private final Optional<FieldPath> returnScope;
  private final Optional<SortedSetDocValuesReaderState> maybeFacetsState;
  private final Optional<TokenFacetsStateCache> maybeTokenFacetsStateCache;

  MongotDrillSideways(
      IndexSearcher searcher,
      FacetsConfig config,
      FacetCollector collector,
      LuceneFacetContext facetContext,
      Optional<FieldPath> returnScope,
      Optional<SortedSetDocValuesReaderState> maybeFacetsState,
      Optional<TokenFacetsStateCache> maybeTokenFacetsStateCache,
      Optional<NamedExecutorService> optimizedDrillSidewaysExecutor) {
    this(
        searcher,
        config,
        collector,
        facetContext,
        returnScope,
        maybeFacetsState,
        maybeTokenFacetsStateCache,
        optimizedDrillSidewaysExecutor.map(WorkSharingExecutor::new).orElse(null));
  }

  private MongotDrillSideways(
      IndexSearcher searcher,
      FacetsConfig config,
      FacetCollector collector,
      LuceneFacetContext facetContext,
      Optional<FieldPath> returnScope,
      Optional<SortedSetDocValuesReaderState> maybeFacetsState,
      Optional<TokenFacetsStateCache> maybeTokenFacetsStateCache,
      @Nullable WorkSharingExecutor workSharingExecutor) {
    /* Passing taxoReader and state as null here as they are used only in buildFacetsResult(),
    which has been overridden here */
    super(searcher, config, null, null, workSharingExecutor);
    this.workSharingExecutor = Optional.ofNullable(workSharingExecutor);
    this.collector = collector;
    this.facetContext = facetContext;
    this.returnScope = returnScope;
    this.maybeFacetsState = maybeFacetsState;
    this.maybeTokenFacetsStateCache = maybeTokenFacetsStateCache;
  }

  // Lucene indexes MultiFacets by field path. The same field can have several named projections,
  // each with its own match population, ranges, and counts.
  private record Projection(Facets facets, long population) {}

  private static final class ProjectedFacets extends MultiFacets {
    private final Map<String, Projection> byName;

    ProjectedFacets(Map<String, Facets> byPath, Map<String, Projection> byName) {
      super(byPath);
      this.byName = byName;
    }
  }

  static Facets facetsForDimension(DrillSidewaysResult result, String dimension) {
    return result.facets instanceof ProjectedFacets projected
        ? projected.byName.get(dimension).facets()
        : result.facets;
  }

  static long defaultBucketPopulation(DrillSidewaysResult result, String dimension) {
    if (result.facets instanceof ProjectedFacets projected) {
      return projected.byName.get(dimension).population();
    }
    // A native Lucene result carries its per-dimension match sets directly.
    if (result.drillSidewaysDims != null) {
      for (int i = 0; i < result.drillSidewaysDims.length; i++) {
        if (result.drillSidewaysDims[i].equals(dimension)) {
          return population(result.drillSidewaysFacetsCollector[i]);
        }
      }
    }
    throw new IllegalStateException("Missing drill-sideways matches for facet " + dimension);
  }

  private static long population(FacetsCollector matches) {
    return matches.getMatchingDocs().stream()
        .mapToLong(FacetsCollector.MatchingDocs::totalHits)
        .sum();
  }

  @Override
  protected Facets buildFacetsResult(
      @Nullable FacetsCollector ignoredDrillDowns,
      FacetsCollector[] drillSideways,
      String[] drillSidewaysDims)
      throws IOException {
    // This represents all the facets we want counts over
    Map<String, Facets> byPath = new HashMap<>();
    Map<String, Projection> byName = new HashMap<>();

    List<String> emptyStateLuceneFieldNames = new ArrayList<>();
    for (int i = 0; i < drillSideways.length; i++) {
      String dim = drillSidewaysDims[i];
      FacetDefinition facetDefinition = this.collector.facetDefinitions().get(dim);
      Map<String, Facets> dimToDrillSidewaysFacets = new HashMap<>(1);
      long population =
          facetDefinition instanceof FacetDefinition.BoundaryFacetDefinition<?> boundary
                  && boundary.defaultBucketName().isPresent()
              ? population(drillSideways[i])
              : 0;

      try {
        switch (facetDefinition) {
          case FacetDefinition.StringFacetDefinition stringFacetDefinition -> {
            FacetableStringFieldDefinition fieldDefinition =
                this.facetContext.getStringFacetFieldDefinition(
                    stringFacetDefinition, this.returnScope);

            String path = stringFacetDefinition.path();

            if (this.maybeTokenFacetsStateCache.isPresent()
                && this.facetContext
                    .tokenColumnForStringFacetAliases(stringFacetDefinition, this.returnScope)
                    .isPresent()) {
              dimToDrillSidewaysFacets.put(
                  path,
                  LuceneFacetResultUtil.countStringFacetAliases(
                      this.facetContext,
                      stringFacetDefinition,
                      this.returnScope,
                      drillSideways[i]));
            } else if (fieldDefinition.getType() == FieldTypeDefinition.Type.TOKEN) {
              addFacetOrTagEmptyNameToken(
                  path, dimToDrillSidewaysFacets, emptyStateLuceneFieldNames, drillSideways[i]);
            } else if (fieldDefinition.getType() == FieldTypeDefinition.Type.STRING_FACET) {
              addFacetOrTagEmptyNameStringFacet(
                  dimToDrillSidewaysFacets, emptyStateLuceneFieldNames, path, drillSideways[i]);
            } else {
              throw new UnsupportedOperationException(
                  "Unknown string facet type : " + fieldDefinition.getClass());
            }
          }

          case FacetDefinition.BoundaryFacetDefinition<?> boundary -> {
            String name = this.facetContext.getBoundaryFacetPath(boundary, this.returnScope);
            dimToDrillSidewaysFacets.put(
                name,
                LuceneFacetResultUtil.countRanges(
                    this.facetContext, boundary, this.returnScope, drillSideways[i]));
          }
        }
        byPath.putAll(dimToDrillSidewaysFacets);
        byName.put(dim, new Projection(new MultiFacets(dimToDrillSidewaysFacets), population));
      } catch (InvalidQueryException e) {
        // This Runtime exception is actually caught in the public MongotDrillSideways.searchSafe()
        // method and the unwrapped checked exception is rethrown.
        throw new RuntimeException(e);
      }
    }

    if (!emptyStateLuceneFieldNames.isEmpty()) {
      FLOGGER.atInfo().atMostEvery(1, TimeUnit.HOURS).log(
          "TokenSsdvFacetState is empty for LuceneFieldName: %s", emptyStateLuceneFieldNames);
    }
    return new ProjectedFacets(byPath, byName);
  }

  DrillSidewaysResult facetResult(String dimension, FacetsCollector matches)
      throws IOException, InvalidQueryException {
    var collectors = new FacetsCollector[] {matches};
    var dimensions = new String[] {dimension};
    try {
      return new DrillSidewaysResult(
          buildFacetsResult(null, collectors, dimensions), null, null, null, null);
    } catch (RuntimeException e) {
      CheckedExceptionUtils.propagateCheckedIfType(e, InvalidQueryException.class);
      throw e;
    }
  }

  @VisibleForTesting
  Facets buildFacetsResult(FacetsCollector[] drillSideways, String[] drillSidewaysDims)
      throws IOException {
    // Passing drill downs as null as a different flow is used for handling drill down queries
    return buildFacetsResult(null, drillSideways, drillSidewaysDims);
  }

  private void addFacetOrTagEmptyNameStringFacet(
      Map<String, Facets> dimToDrillSidewaysFacets,
      List<String> emptyStateLuceneFieldNames,
      String path,
      FacetsCollector drillSidewaysCollector)
      throws IOException {
    if (this.maybeFacetsState.isPresent()) {
      SortedSetDocValuesReaderState facetsState = this.maybeFacetsState.get();
      dimToDrillSidewaysFacets.put(
          path, new SortedSetDocValuesFacetCounts(facetsState, drillSidewaysCollector));
    } else {
      emptyStateLuceneFieldNames.add(path);
    }
  }

  private void addFacetOrTagEmptyNameToken(
      String path,
      Map<String, Facets> dimToDrillSidewaysFacets,
      List<String> emptyStateLuceneFieldNames,
      FacetsCollector drillSidewaysCollector)
      throws InvalidQueryException, IOException {

    if (this.maybeTokenFacetsStateCache.isEmpty()) {
      throw new InvalidQueryException(
          String.format(
              "Faceting over token fields is not enabled. Facets %s are indexed as tokens."
                  + " Please remove them from this query, or index the fields as stringFacet",
              this.collector.facetDefinitions().keySet()));
    }

    String luceneDim =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse(path), this.returnScope);
    Optional<TokenSsdvFacetState> maybeTokenState =
        this.maybeTokenFacetsStateCache.get().get(luceneDim);
    if (maybeTokenState.isPresent()) {
      TokenSsdvFacetState tokenState = maybeTokenState.get();
      dimToDrillSidewaysFacets.put(
          luceneDim,
          new com.xgen.mongot.index.lucene.facet.SortedSetDocValuesFacetCounts(
              tokenState, drillSidewaysCollector));
    } else {
      emptyStateLuceneFieldNames.add(luceneDim);
    }
  }

  /**
   * Overrides base {@link DrillSideways#search} to throw exception to encourage safer {@link
   * MongotDrillSideways#searchSafe}
   *
   * @deprecated use {@link MongotDrillSideways#searchSafe} instead for better checked exceptions
   */
  @Deprecated
  @Override
  public <R> ConcurrentDrillSidewaysResult<R> search(
      DrillDownQuery query, CollectorManager<?, R> hitCollectorManager) throws IOException {
    throw new UnsupportedOperationException("Please use searchSafe() instead");
  }

  public <R> ConcurrentDrillSidewaysResult<R> searchSafe(
      DrillDownQuery query, CollectorManager<?, R> hitCollectorManager)
      throws IOException, InvalidQueryException {
    try (var unused = this.workSharingExecutor.map(WorkSharingExecutor::openScope).orElse(null)) {
      try {
        return super.search(query, hitCollectorManager);
      } catch (RuntimeException e) {
        if (e.getCause() instanceof ExecutionException worker
            && worker.getCause() instanceof ComputedFields.EvaluationException failure) {
          throw failure;
        }
        throw e;
      }
    } catch (RuntimeException e) {
      CheckedExceptionUtils.propagateCheckedIfType(e, InvalidQueryException.class);
      throw e;
    }
  }
}
