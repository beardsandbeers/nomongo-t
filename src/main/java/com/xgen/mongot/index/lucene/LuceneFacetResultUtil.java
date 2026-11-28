package com.xgen.mongot.index.lucene;

import com.xgen.mongot.index.CountResult;
import com.xgen.mongot.index.definition.FieldTypeDefinition;
import com.xgen.mongot.index.lucene.explain.explainers.FacetFeatureExplainer;
import com.xgen.mongot.index.lucene.explain.timing.ExplainTimings;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.facet.QueryTimeStringFacetCounts;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.collectors.FacetDefinition;
import com.xgen.mongot.index.query.counts.Count;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.timers.InvocationCountingTimer;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.lucene.facet.FacetResult;
import org.apache.lucene.facet.Facets;
import org.apache.lucene.facet.FacetsCollector;
import org.apache.lucene.facet.range.LongRangeFacetCounts;

public class LuceneFacetResultUtil {

  static LongRangeFacetCounts countRanges(
      LuceneFacetContext context,
      FacetDefinition.BoundaryFacetDefinition<?> facet,
      Optional<FieldPath> root,
      FacetsCollector collector)
      throws InvalidQueryException, IOException {
    String name = context.getBoundaryFacetPath(facet, root);
    var mixed =
        context.boundaryBucketOrdinals(facet, root, context.getBoundaryFacetFieldType(facet, root));
    return mixed.isPresent()
        ? new LongRangeFacetCounts(
            name, mixed.get(), collector, LuceneFacetContext.ordinalRanges(facet))
        : new LongRangeFacetCounts(name, collector, context.getRanges(facet, root));
  }

  static FacetResult getBoundaryFacetResult(
      FacetDefinition.BoundaryFacetDefinition<?> boundaryDefinition,
      LuceneFacetContext facetContext,
      FacetsCollector facetsCollector,
      Optional<FieldPath> returnScope)
      throws IOException, InvalidQueryException {
    String path = facetContext.getBoundaryFacetPath(boundaryDefinition, returnScope);
    Optional<ExplainTimings> timings =
        Explain.getQueryInfo()
            .map(
                queryInfo ->
                    queryInfo
                        .getFeatureExplainer(
                            FacetFeatureExplainer.class, FacetFeatureExplainer::new)
                        .getCreateCountTimings());

    LongRangeFacetCounts facetCounts;
    try (var unused =
        new InvocationCountingTimer.AutocloseableOptional<>(
            timings.map(t -> t.split(ExplainTimings.Type.GENERATE_FACET_COUNTS)))) {
      facetCounts = countRanges(facetContext, boundaryDefinition, returnScope, facetsCollector);
    }

    return facetCounts.getAllChildren(path);
  }

  record StringFacetGroups(
      Map<String, FacetDefinition.StringFacetDefinition> legacy,
      Map<String, FacetDefinition.StringFacetDefinition> token,
      Map<String, FacetDefinition.StringFacetDefinition> aliases) {}

  static StringFacetGroups groupFacetableStringDefinitions(
      LuceneFacetContext facetContext,
      Map<String, FacetDefinition> stringFacetDefinitions,
      Optional<FieldPath> returnScope,
      boolean tokenFacetsEnabled)
      throws InvalidQueryException {
    var groups = new StringFacetGroups(new HashMap<>(), new HashMap<>(), new HashMap<>());
    for (var entry : stringFacetDefinitions.entrySet()) {
      if (!(entry.getValue() instanceof FacetDefinition.StringFacetDefinition definition)) {
        continue;
      }
      if (tokenFacetsEnabled
          && facetContext.tokenColumnForStringFacetAliases(definition, returnScope).isPresent()) {
        groups.aliases().put(entry.getKey(), definition);
      } else {
        var type = facetContext.getStringFacetFieldDefinition(definition, returnScope).getType();
        var destination = type == FieldTypeDefinition.Type.TOKEN ? groups.token() : groups.legacy();
        destination.put(entry.getKey(), definition);
      }
    }
    return groups;
  }

  static Facets countStringFacetAliases(
      LuceneFacetContext context,
      FacetDefinition.StringFacetDefinition definition,
      Optional<FieldPath> returnScope,
      FacetsCollector collector)
      throws IOException, InvalidQueryException {
    var tokenColumn =
        context.tokenColumnForStringFacetAliases(definition, returnScope).orElseThrow();
    return QueryTimeStringFacetCounts.forBsonAliases(definition.path(), tokenColumn, collector);
  }

  static CountResult getCount(long count, Count.Type countType) {
    return switch (countType) {
      case TOTAL -> CountResult.totalCount(count);
      case LOWER_BOUND -> CountResult.lowerBoundCount(count);
    };
  }

  static Optional<FacetFeatureExplainer> getFacetFeatureExplainer() {
    return Explain.getQueryInfo()
        .map(
            queryInfo ->
                queryInfo.getFeatureExplainer(
                    FacetFeatureExplainer.class, FacetFeatureExplainer::new));
  }
}
