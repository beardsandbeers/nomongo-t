package com.xgen.mongot.server.command.search;

import static com.xgen.mongot.util.Check.checkState;

import com.google.common.collect.ImmutableList;
import com.xgen.mongot.featureflag.Feature;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.query.CollectorQuery;
import com.xgen.mongot.index.query.OperatorQuery;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.aggregation.AggregationRegistry;
import com.xgen.mongot.index.query.aggregation.ShardMergeKey;
import com.xgen.mongot.index.query.aggregation.ShardMergePipelineBuilder;
import com.xgen.mongot.index.query.aggregation.TopAggregationSpec;
import com.xgen.mongot.index.query.collectors.AggregationCollector;
import com.xgen.mongot.index.query.collectors.AggregationSpecBuilder;
import com.xgen.mongot.index.query.collectors.AggregationValidator;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.index.query.collectors.FacetDefinition;
import com.xgen.mongot.index.query.counts.Count;
import com.xgen.mongot.index.query.sort.MongotSortField;
import com.xgen.mongot.index.query.sort.Sort;
import com.xgen.mongot.index.query.sort.SortBetaV1;
import com.xgen.mongot.index.query.sort.SortSpec;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.server.command.search.definition.PlanShardedSearchCommandResponseDefinition;
import com.xgen.mongot.server.command.search.definition.PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan;
import com.xgen.mongot.server.command.search.definition.request.PlanShardedSearchCommandDefinition;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;

public class ShardedSearchPlanner {

  public static final String FACET_TYPE = "facet";

  /**
   * Accepts a deserialized query and the supported searchFeatures of a MongoDB deployment and
   * generates a ShardedSearchPlan.
   *
   * <p>Aggregation merge planning does not use index field metadata: boundary grouping keys and
   * default-bucket labels come from the query. Execution-time encoding still requires a {@link
   * AggregationSpecBuilder.BoundaryFieldResolver}.
   */
  static PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan planSearch(
      SearchQuery queryDefinition,
      PlanShardedSearchCommandDefinition.SearchFeatures searchFeatures,
      FeatureFlags featureFlags)
      throws ShardedSearchPlannerException {
    return planSearch(
        queryDefinition, searchFeatures, featureFlags, /* enforceRequestedBucketLimit= */ true);
  }

  /**
   * Same as {@link #planSearch} with an explicit requested-bucket-cap gate. When {@code
   * enforceRequestedBucketLimit} is true, a tree whose requested bucket space exceeds {@link
   * TopAggregationSpec#MAX_REQUESTED_BUCKETS} is rejected using the spec already built for the
   * merge pipeline.
   */
  static PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan planSearch(
      SearchQuery queryDefinition,
      PlanShardedSearchCommandDefinition.SearchFeatures searchFeatures,
      FeatureFlags featureFlags,
      boolean enforceRequestedBucketLimit)
      throws ShardedSearchPlannerException {
    BsonDocument sortSpec = validateQueryAndConstructSortSpec(searchFeatures, queryDefinition);
    List<BsonDocument> metaPipeline =
        getShardedSearchMetaPipeline(queryDefinition, featureFlags, enforceRequestedBucketLimit);
    // Only explicit field sorts need binary terms. In particular, searchBefore without a sort
    // synthesizes a score-only sort and sortBetaV1 keeps its historical merge protocol.
    boolean binarySortKeys =
        featureFlags.isEnabled(Feature.BINARY_SHARD_SORT_KEYS)
            && queryDefinition.rawSortSpec().orElse(null) instanceof Sort sort
            && sort.getSortFields().stream()
                .anyMatch(field -> field.options() instanceof UserFieldSortOptions);
    return new ShardedSearchPlan(
        metaPipeline,
        sortSpec,
        binarySortKeys
            ? ShardedSearchPlan.BINARY_SORT_PROTOCOL_VERSION
            : ShardedSearchPlan.LEGACY_PROTOCOL_VERSION);
  }

  /**
   * Validates that the query can be satisfied by cross-referencing its specifications with the
   * supported searchFeatures of a particular MongoDB deployment and generates a SortSpec.
   */
  private static BsonDocument validateQueryAndConstructSortSpec(
      PlanShardedSearchCommandDefinition.SearchFeatures searchFeatures, SearchQuery query)
      throws ShardedSearchPlannerException {
    Optional<SortSpec> sortSpec = query.sortSpec();
    if (sortSpec.isEmpty()) {
      return PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan.DEFAULT_SORT_SPEC;
    }

    return switch (sortSpec.get()) {
      case SortBetaV1 sortBetaV1 ->
          // Do not change sortBetaV1 behavior on sharded clusters; sharded merge behavior may be
          // incorrect. See https://jira.mongodb.org/browse/CLOUDP-184455 for more detail.
          PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan.DEFAULT_SORT_SPEC;
      case Sort sort -> {
        if (!searchFeatures.supportsShardedSort()) {
          throw new ShardedSearchPlannerException(
              "Sharded sort is not supported for this MongoDB deployment");
        }
        yield constructSortSpec(sort);
      }
    };
  }

  /**
   * Creates a pipeline that details how to merge metadata results against a sharded collection. See
   * <a href="https://github.com/10gen/mongot/blob/master/docs/protocol/search.md#sharded-search">*
   * this section</a> in the search docs for more details.
   *
   * @param query the $search query made against a sharded collection
   * @param featureFlags feature flags governing optional search behavior (e.g. aggregation)
   * @param enforceRequestedBucketLimit when true, reject a tree whose requested bucket space
   *     exceeds {@link TopAggregationSpec#MAX_REQUESTED_BUCKETS}
   * @return the pipeline to execute over the sharded metadata results
   */
  private static List<BsonDocument> getShardedSearchMetaPipeline(
      SearchQuery query, FeatureFlags featureFlags, boolean enforceRequestedBucketLimit)
      throws ShardedSearchPlannerException {
    String countType = query.count().type() == Count.Type.LOWER_BOUND ? "lowerBound" : "total";

    // If the Query is a CollectorQuery, then get facet definitions from the FacetCollector and
    // build the facet results pipeline in the $facet stage and facet bucket formatting in the
    // $replaceWith stage.
    return switch (query) {
      case CollectorQuery collectorQuery -> {
        switch (collectorQuery.collector()) {
          case FacetCollector facetCollector -> {
            Map<String, FacetDefinition> facetDefinitions = facetCollector.facetDefinitions();
            yield buildMetaPipeline(countType, Optional.of(facetDefinitions));
          }
          case AggregationCollector aggregationCollector -> {
            if (!featureFlags.isEnabled(Feature.SEARCH_AGGREGATION)) {
              throw new ShardedSearchPlannerException(
                  "Aggregation is not enabled. Please contact support.");
            }
            yield buildAggregationMetaPipeline(
                countType, aggregationCollector, query.rawSortSpec(), enforceRequestedBucketLimit);
          }
        }
      }
      case OperatorQuery operatorQuery -> buildMetaPipeline(countType, Optional.empty());
    };
  }

  /**
   * Build the sharded merge pipeline for the unified aggregation framework. Parses the collector
   * into an {@link com.xgen.mongot.index.query.aggregation.AggregationSpec} tree and walks it via
   * {@link com.xgen.mongot.index.query.aggregation.AggregationSpec#buildShardMergePipeline}.
   */
  private static List<BsonDocument> buildAggregationMetaPipeline(
      String countType,
      AggregationCollector aggregationCollector,
      Optional<SortSpec> sortSpec,
      boolean enforceRequestedBucketLimit)
      throws ShardedSearchPlannerException {
    try {
      TopAggregationSpec spec =
          AggregationSpecBuilder.toTopLevelSpec(
              aggregationCollector, AggregationRegistry.getInstance(), Optional.empty());
      if (enforceRequestedBucketLimit) {
        AggregationValidator.validateRequestedBuckets(spec);
      }
      List<Integer> sortDirs = sortSpec.map(ShardedSearchPlanner::sortDirections).orElse(List.of());
      ShardMergePipelineBuilder builder = spec.newShardMergePipelineBuilder(sortDirs);
      return builder.build(countType);
    } catch (IllegalArgumentException | IllegalStateException e) {
      throw new ShardedSearchPlannerException(
          "Failed to build aggregation merge pipeline: " + e.getMessage(), e);
    } catch (AggregationValidator.AggregationValidationException e) {
      String message = e.getMessage();
      throw new ShardedSearchPlannerException(message == null ? e.toString() : message, e);
    }
  }

  /**
   * Directions of the query's sort fields, for the {@code first}/{@code last} shard merge.
   *
   * <p>Both sort syntaxes are read the same way. Unlike the {@code $searchSortValues} merge-sort of
   * ordinary results, which sortBetaV1 opts out of (CLOUDP-184455) because mongos cannot reproduce
   * its ordering, this key is materialized by the aggregation accumulators themselves, so the
   * direction is all mongod needs on top of it.
   *
   * <p>A {@code $meta} sort component is not rejected here: {@code
   * AggregationValidator#validateSort} owns that rule on the shard, and leaving it there keeps one
   * error message rather than two.
   */
  private static List<Integer> sortDirections(SortSpec sortSpec) {
    return sortSpec.getSortFields().stream()
        .map(sortField -> sortField.options().order().intValue)
        .toList();
  }

  private static BsonDocument constructSortSpec(Sort sort) {
    checkState(!sort.getSortFields().isEmpty(), "There must be 1 or more SortFields");
    BsonDocument doc = new BsonDocument();
    String sortSpecKeyFormat = "$searchSortValues._%s";
    ImmutableList<MongotSortField> sortFields = sort.getSortFields();
    for (int i = 0; i < sortFields.size(); i++) {
      doc.put(
          String.format(sortSpecKeyFormat, i),
          new BsonInt32(sortFields.get(i).options().order().intValue));
    }

    return doc;
  }

  private static List<BsonDocument> buildMetaPipeline(
      String countType, Optional<Map<String, FacetDefinition>> facetDefinitions) {
    var countBranch =
        new BsonArray(
            List.of(
                new BsonDocument(
                    "$match",
                    new BsonDocument(
                        "_id.type", new BsonDocument("$eq", new BsonString("count"))))));
    var branches = new BsonDocument("count", countBranch);
    var output =
        new BsonDocument(
            "count",
            new BsonDocument(
                countType, new BsonDocument("$first", new BsonString("$count.value"))));
    var fields = new BsonArray();
    // Only private names become pipeline field paths. Preserve public names as literal BSON keys.
    for (var entry : facetDefinitions.orElse(Map.of()).entrySet()) {
      String slot = "f" + fields.size();
      String name = entry.getKey();
      branches.put(slot, getFacetBuckets(entry.getValue(), name));
      var buckets =
          new BsonDocument(
              "$map",
              new BsonDocument("input", new BsonString("$" + slot))
                  .append("as", new BsonString("bucket"))
                  .append(
                      "in",
                      new BsonDocument(
                              "_id", ShardMergeKey.decode(new BsonString("$$bucket._id.bucket")))
                          .append("count", new BsonString("$$bucket.value"))));
      fields.add(
          new BsonDocument("k", new BsonDocument("$literal", new BsonString(name)))
              .append("v", new BsonDocument("buckets", buckets)));
    }
    if (!fields.isEmpty()) {
      output.put("facet", new BsonDocument("$arrayToObject", new BsonArray(List.of(fields))));
    }
    return List.of(
        getGroupStage(!fields.isEmpty()),
        new BsonDocument("$facet", branches),
        new BsonDocument("$replaceWith", output));
  }

  /** The $group stage aggregates counts for each (type, path, bucket) combination. */
  private static BsonDocument getGroupStage(boolean hasFacets) {
    BsonDocument idDoc =
        new BsonDocument()
            .append("type", new BsonString("$type"))
            .append("tag", new BsonString("$tag"))
            .append("bucket", new BsonString("$bucket"));
    if (hasFacets) {
      // The public tag is a BSON field name, so it can already be used as a binary key without
      // escaping. mongod applies the request collation to values but never to field names.
      var tag =
          new BsonDocument(
              "$ifNull", new BsonArray(List.of(new BsonString("$tag"), new BsonString(""))));
      var pair = new BsonDocument("k", tag).append("v", BsonBoolean.TRUE);
      idDoc.put(
          "tag",
          new BsonDocument("$arrayToObject", new BsonArray(List.of(new BsonArray(List.of(pair))))));
      idDoc.put("bucket", ShardMergeKey.encode(new BsonString("$bucket")));
    }
    BsonDocument valueDoc = new BsonDocument("$sum", new BsonString("$count"));
    return new BsonDocument(
        "$group", new BsonDocument().append("_id", idDoc).append("value", valueDoc));
  }

  private static BsonArray getFacetBuckets(FacetDefinition facet, String facetName) {
    return switch (facet) {
      case FacetDefinition.StringFacetDefinition stringFacetDefinition ->
          buildStringFacetBucket(stringFacetDefinition, facetName);
      case FacetDefinition.DateFacetDefinition dateFacetDefinition ->
          buildDateFacetBucket(facetName);
      case FacetDefinition.NumericFacetDefinition numericFacetDefinition ->
          buildNumericFacetBucket(facetName);
    };
  }

  private static BsonDocument matchFacet(String facetName) {
    return new BsonDocument(
        "$match",
        new BsonDocument("_id.type", new BsonDocument("$eq", new BsonString(FACET_TYPE)))
            .append(
                "_id.tag", new BsonDocument("$eq", new BsonDocument(facetName, BsonBoolean.TRUE))));
  }

  private static BsonArray buildStringFacetBucket(
      FacetDefinition.StringFacetDefinition facet, String facetName) {
    return new BsonArray(
        List.of(
            matchFacet(facetName),
            new BsonDocument(
                "$sort",
                new BsonDocument("value", new BsonInt32(-1)).append("_id", new BsonInt32(1))),
            new BsonDocument("$limit", new BsonInt32(facet.numBuckets()))));
  }

  private static BsonArray buildNumericFacetBucket(String facetName) {
    return new BsonArray(
        List.of(
            matchFacet(facetName),
            new BsonDocument("$sort", new BsonDocument("_id.bucket", new BsonInt32(1)))));
  }

  private static BsonArray buildDateFacetBucket(String facetName) {
    return new BsonArray(
        List.of(
            matchFacet(facetName),
            // The default label is always a string, even when it looks like an epoch timestamp.
            new BsonDocument(
                "$addFields",
                new BsonDocument(
                    "isDefault",
                    new BsonDocument(
                        "$eq",
                        new BsonArray(
                            List.of(
                                new BsonDocument(
                                    "$type", ShardMergeKey.decode(new BsonString("$_id.bucket"))),
                                new BsonString("string")))))),
            new BsonDocument(
                "$sort",
                new BsonDocument("isDefault", new BsonInt32(1))
                    .append("_id.bucket", new BsonInt32(1)))));
  }
}
