package com.xgen.mongot.index.lucene;

import static com.xgen.mongot.util.Check.checkState;

import com.xgen.mongot.index.lucene.explain.explainers.FacetFeatureExplainer;
import com.xgen.mongot.index.lucene.facet.TokenFacetsCardinalityLimitExceededException;
import com.xgen.mongot.index.lucene.facet.TokenFacetsStateCache;
import com.xgen.mongot.index.lucene.facet.TokenSsdvFacetState;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.query.CollectorQuery;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.ReturnScope;
import com.xgen.mongot.index.query.collectors.AggregationCollector;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.index.query.collectors.FacetDefinition;
import com.xgen.mongot.util.CheckedStream;
import com.xgen.mongot.util.FieldPath;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.function.Function;
import org.apache.lucene.facet.DrillSideways.DrillSidewaysResult;
import org.apache.lucene.facet.FacetResult;
import org.apache.lucene.facet.Facets;
import org.apache.lucene.facet.sortedset.SortedSetDocValuesReaderState;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;

public class LuceneFacetDrillSidewaysMetaBatchProducerFactory {

  static LuceneFacetCollectorMetaBatchProducer create(
      CollectorQuery collectorQuery,
      LuceneFacetContext facetContext,
      LuceneIndexSearcherReference searcherReference,
      TopDocs topDocs,
      Function<String, Optional<DrillSidewaysResult>> facetToDrillSidewaysResultConverter,
      Optional<FacetFeatureExplainer> explainer)
      throws IOException, InterruptedException, InvalidQueryException {
    // Ensure that we have an exact count.
    checkState(
        topDocs.totalHits.relation() == TotalHits.Relation.EQUAL_TO,
        "LuceneFacetDrillSidewaysMetaBatchProducer requires an exact count.");
    Optional<FieldPath> returnScope = collectorQuery.returnScope().map(ReturnScope::path);

    switch (collectorQuery.collector()) {
      case FacetCollector facetCollector:
        Map<FacetDefinition.Type, Map<String, FacetDefinition>> typeToFacetToDefinition =
            facetCollector.getFacetDefinitionsByType();

        Queue<LuceneMetaBucketProducer> bucketProducers = new LinkedList<>();
        // Add bucket producers for number, date, and string facets.
        bucketProducers.addAll(
            getBoundaryBucketProducers(
                typeToFacetToDefinition.get(FacetDefinition.Type.NUMBER),
                facetContext,
                facetToDrillSidewaysResultConverter,
                returnScope));

        bucketProducers.addAll(
            getBoundaryBucketProducers(
                typeToFacetToDefinition.get(FacetDefinition.Type.DATE),
                facetContext,
                facetToDrillSidewaysResultConverter,
                returnScope));

        bucketProducers.addAll(
            getStringBucketProducers(
                typeToFacetToDefinition.get(FacetDefinition.Type.STRING),
                facetContext,
                searcherReference,
                facetToDrillSidewaysResultConverter,
                returnScope,
                explainer));

        return new LuceneFacetCollectorMetaBatchProducer(
            topDocs.totalHits.value(), bucketProducers, facetCollector);
      case AggregationCollector aggregationCollector:
        throw new UnsupportedOperationException(
            "Aggregation is not supported for DrillSideways query yet");
    }
  }

  private static List<LuceneMetaBucketProducer> getBoundaryBucketProducers(
      Map<String, FacetDefinition> facetToDefinition,
      LuceneFacetContext facetContext,
      Function<String, Optional<DrillSidewaysResult>> facetToDrillSidewaysResultConverter,
      Optional<FieldPath> returnScope)
      throws IOException, InvalidQueryException {
    return CheckedStream.from(
            facetToDefinition.entrySet().stream()
                .filter(
                    entry -> facetToDrillSidewaysResultConverter.apply(entry.getKey()).isPresent()))
        .<LuceneMetaBucketProducer, IOException, InvalidQueryException>
            mapAndCollectCheckedBiValueException(
                entry -> {
                  var facetDefinition =
                      ((FacetDefinition.BoundaryFacetDefinition<?>) entry.getValue());
                  var projected =
                      facetToDrillSidewaysResultConverter.apply(entry.getKey()).orElseThrow();
                  FacetResult facetResult =
                      getBoundaryFacetResult(
                          facetDefinition, facetContext, projected, entry.getKey(), returnScope);
                  long population =
                      facetDefinition.defaultBucketName().isPresent()
                          ? MongotDrillSideways.defaultBucketPopulation(projected, entry.getKey())
                          : 0;
                  return LuceneBoundaryFacetMetaBucketProducer.create(
                      facetResult, entry.getKey(), facetDefinition, population);
                });
  }

  private static FacetResult getBoundaryFacetResult(
      FacetDefinition.BoundaryFacetDefinition<?> boundaryDefinition,
      LuceneFacetContext facetContext,
      DrillSidewaysResult drillSidewaysResult,
      String facetName,
      Optional<FieldPath> returnScope)
      throws IOException, InvalidQueryException {
    String path = facetContext.getBoundaryFacetPath(boundaryDefinition, returnScope);
    return MongotDrillSideways.facetsForDimension(drillSidewaysResult, facetName)
        .getAllChildren(path);
  }

  private static List<LuceneMetaBucketProducer> getStringBucketProducers(
      Map<String, FacetDefinition> stringFacetToDefinition,
      LuceneFacetContext facetContext,
      LuceneIndexSearcherReference searcherReference,
      Function<String, Optional<DrillSidewaysResult>> facetToDrillSidewaysResultsConverter,
      Optional<FieldPath> returnScope,
      Optional<FacetFeatureExplainer> explainer)
      throws IOException, InvalidQueryException {

    var searcher = searcherReference.getIndexSearcher();

    if (stringFacetToDefinition.isEmpty()) {
      return List.of();
    }

    var stringFacetGroups =
        LuceneFacetResultUtil.groupFacetableStringDefinitions(
            facetContext,
            stringFacetToDefinition,
            returnScope,
            searcher.getTokenFacetsStateCache().isPresent());

    List<LuceneMetaBucketProducer> stringFacetFieldProducers =
        getStringFacetFieldProducers(
            stringFacetGroups.legacy(), facetToDrillSidewaysResultsConverter, searcher, explainer);
    List<LuceneMetaBucketProducer> tokenFieldProducers =
        getTokenFieldProducers(
            stringFacetGroups.token(),
            facetToDrillSidewaysResultsConverter,
            returnScope,
            searcher,
            explainer);

    List<LuceneMetaBucketProducer> producers = new ArrayList<>(stringFacetFieldProducers);
    producers.addAll(tokenFieldProducers);
    for (var entry : stringFacetGroups.aliases().entrySet()) {
      var result = facetToDrillSidewaysResultsConverter.apply(entry.getKey());
      if (result.isPresent()) {
        producers.add(
            LuceneStringFacetMetaBucketProducer.create(
                MongotDrillSideways.facetsForDimension(result.get(), entry.getKey())
                    .getAllChildren(entry.getValue().path()),
                entry.getKey()));
      }
    }
    return producers;
  }

  private static List<LuceneMetaBucketProducer> getStringFacetFieldProducers(
      Map<String, FacetDefinition.StringFacetDefinition> stringFacetToDefinition,
      Function<String, Optional<DrillSidewaysResult>> facetToDrillSidewaysResultsConverter,
      LuceneIndexSearcher searcher,
      Optional<FacetFeatureExplainer> explainer)
      throws IOException {

    if (searcher.getFacetsState().isEmpty()) {
      return List.of();
    }
    SortedSetDocValuesReaderState facetsState = searcher.getFacetsState().get();
    List<LuceneMetaBucketProducer> producers = new ArrayList<>();

    for (var entry : stringFacetToDefinition.entrySet()) {
      String path = entry.getValue().path();
      Optional<SortedSetDocValuesReaderState.OrdRange> maybeOrdRange =
          Optional.ofNullable(facetsState.getOrdRange(path));
      explainer.ifPresent(
          exp -> exp.addTotalStringFacetCardinalities(entry.getKey(), maybeOrdRange));

      Optional<DrillSidewaysResult> drillSidewaysResult =
          facetToDrillSidewaysResultsConverter.apply(entry.getKey());
      if (drillSidewaysResult.isEmpty()) {
        continue;
      }
      Facets facetCounts =
          MongotDrillSideways.facetsForDimension(drillSidewaysResult.get(), entry.getKey());
      Optional<FacetResult> facetResult = Optional.ofNullable(facetCounts.getAllChildren(path));
      int queriedCardinality = facetResult.map(fr -> fr.labelValues.length).orElse(0);
      explainer.ifPresent(
          exp -> exp.addQueriedStringFacetCardinality(entry.getKey(), queriedCardinality));

      if (facetResult.isPresent()) {
        producers.add(
            LuceneStringFacetMetaBucketProducer.create(facetResult.get(), entry.getKey()));
      }
    }
    return producers;
  }

  private static List<LuceneMetaBucketProducer> getTokenFieldProducers(
      Map<String, FacetDefinition.StringFacetDefinition> stringFacetToDefinition,
      Function<String, Optional<DrillSidewaysResult>> facetToDrillSidewaysResultsConverter,
      Optional<FieldPath> returnScope,
      LuceneIndexSearcher searcher,
      Optional<FacetFeatureExplainer> explainer)
      throws IOException, TokenFacetsCardinalityLimitExceededException {
    if (searcher.getTokenFacetsStateCache().isEmpty()) {
      return List.of();
    }
    TokenFacetsStateCache facetsState = searcher.getTokenFacetsStateCache().get();
    List<LuceneMetaBucketProducer> producers = new ArrayList<>();

    for (var entry : stringFacetToDefinition.entrySet()) {
      String path = entry.getValue().path();
      String lucenePath =
          FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse(path), returnScope);
      Optional<TokenSsdvFacetState> fieldState = facetsState.get(lucenePath);
      explainer.ifPresent(
          exp ->
              exp.addTotalStringFacetCardinalities(
                  entry.getKey(), fieldState.map(state -> state.getOrdRange(lucenePath))));

      Optional<DrillSidewaysResult> maybeDrillSidewaysResult =
          facetToDrillSidewaysResultsConverter.apply(entry.getKey());
      if (maybeDrillSidewaysResult.isEmpty()) {
        continue;
      }
      // Optimized drill-sideways only registers a token facet dim in MultiFacets when
      // TokenSsdvFacetState is present (see MongotDrillSideways#addFacetOrTagEmptyNameToken). If
      // state is empty the dim is omitted, so calling getAllChildren(lucenePath) on the sideways
      // Facets would throw IllegalArgumentException ("invalid dim"). Skip bucket producers.
      if (fieldState.isEmpty()) {
        continue;
      }
      Facets facetCounts =
          MongotDrillSideways.facetsForDimension(maybeDrillSidewaysResult.get(), entry.getKey());

      Optional<FacetResult> facetResult =
          Optional.ofNullable(facetCounts.getAllChildren(lucenePath));
      int queriedCardinality = facetResult.map(fr -> fr.labelValues.length).orElse(0);
      explainer.ifPresent(
          exp -> exp.addQueriedStringFacetCardinality(entry.getKey(), queriedCardinality));

      if (facetResult.isPresent()) {
        producers.add(
            LuceneStringFacetMetaBucketProducer.create(facetResult.get(), entry.getKey()));
      }
    }
    return producers;
  }
}
