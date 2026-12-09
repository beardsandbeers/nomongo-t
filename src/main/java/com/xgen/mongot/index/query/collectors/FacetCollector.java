package com.xgen.mongot.index.query.collectors;

import com.google.common.collect.Maps;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.query.collectors.DrillSidewaysInfoBuilder.DrillSidewaysInfo;
import com.xgen.mongot.index.query.operators.AllDocumentsOperator;
import com.xgen.mongot.index.query.operators.AutocompleteOperator;
import com.xgen.mongot.index.query.operators.CompoundOperator;
import com.xgen.mongot.index.query.operators.EmbeddedDocumentOperator;
import com.xgen.mongot.index.query.operators.EqualsOperator;
import com.xgen.mongot.index.query.operators.ExistsOperator;
import com.xgen.mongot.index.query.operators.GeoShapeOperator;
import com.xgen.mongot.index.query.operators.GeoWithinOperator;
import com.xgen.mongot.index.query.operators.HasAncestorOperator;
import com.xgen.mongot.index.query.operators.HasRootOperator;
import com.xgen.mongot.index.query.operators.InOperator;
import com.xgen.mongot.index.query.operators.JoinOperator;
import com.xgen.mongot.index.query.operators.KnnBetaOperator;
import com.xgen.mongot.index.query.operators.MaterializedJoinOperator;
import com.xgen.mongot.index.query.operators.MoreLikeThisOperator;
import com.xgen.mongot.index.query.operators.NearOperator;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.operators.PhraseOperator;
import com.xgen.mongot.index.query.operators.QueryStringOperator;
import com.xgen.mongot.index.query.operators.RangeOperator;
import com.xgen.mongot.index.query.operators.SearchOperator;
import com.xgen.mongot.index.query.operators.SpanOperator;
import com.xgen.mongot.index.query.operators.TermLevelOperator;
import com.xgen.mongot.index.query.operators.TermOperator;
import com.xgen.mongot.index.query.operators.TextOperator;
import com.xgen.mongot.index.query.operators.VectorSearchOperator;
import com.xgen.mongot.index.query.scores.Score;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.mongot.util.bson.parser.BsonDocumentBuilder;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.bson.parser.DocumentParser;
import com.xgen.mongot.util.bson.parser.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import org.bson.BsonValue;

/**
 * FacetCollector
 *
 * @param facetDefinitions Keyed by facet name.
 */
public record FacetCollector(
    Operator operator,
    Map<String, FacetDefinition> facetDefinitions,
    Optional<DrillSidewaysInfo> drillSidewaysInfo)
    implements Collector {

  private static class Fields {
    private static final Field.WithDefault<Operator> OPERATOR =
        Field.builder("operator")
            .classField(Operator::parseForFacetCollector)
            .disallowUnknownFields()
            .optional()
            .withDefault(AllDocumentsOperator.INSTANCE);
    private static final Field.Required<Map<String, FacetDefinition>> FACETS =
        Field.builder("facets")
            .classField(parser -> FacetDefinition.fromBson(parser))
            .disallowUnknownFields()
            .asMap()
            .mustNotBeEmpty()
            .required();
    private static final Field.Required<Map<String, FacetDefinition>> FACETS_10K =
        Field.builder("facets")
            .classField(parser -> FacetDefinition.fromBson(parser, true))
            .disallowUnknownFields()
            .asMap()
            .mustNotBeEmpty()
            .required();
  }

  static boolean containsDoesNotAffect(Operator op) {
    return switch (op) {
      // To avoid recursing through the operator twice, once here to check for doesNotAffect and
      // once in DrillSidewaysInfoBuilder to build operator maps, we set doesNotAffect to true for
      // any query with a nest-able operators (e.g. Compound, EmbeddedDoc) and send the operator to
      // DrillSidewaysInfoBuilder.buildFacetOperators. If the query does not contain doesNotAffect
      // at any interior operator level, buildFacetOperators() creates a non-drill sideways query.
      case CompoundOperator compoundOp -> true;
      case EmbeddedDocumentOperator embeddedDocOp -> true;
      case EqualsOperator equalsOp -> equalsOp.doesNotAffectDefined();
      case InOperator inOp -> inOp.doesNotAffectDefined();
      case RangeOperator rangeOp -> rangeOp.doesNotAffectDefined();

      // Add any new operators here with explicit handling for doesNotAffect
      case JoinOperator ignored -> false;
      case MaterializedJoinOperator ignored -> false;
      case AllDocumentsOperator ignored -> false;
      case AutocompleteOperator ignored -> false;
      case ExistsOperator ignored -> false;
      case GeoShapeOperator ignored -> false;
      case GeoWithinOperator ignored -> false;
      case KnnBetaOperator ignored -> false;
      case VectorSearchOperator ignored -> false;
      case MoreLikeThisOperator ignored -> false;
      case NearOperator ignored -> false;
      case PhraseOperator ignored -> false;
      case QueryStringOperator ignored -> false;
      case SearchOperator ignored -> false;
      case SpanOperator ignored -> false;
      case TermOperator ignored -> false;
      case TermLevelOperator ignored -> false;
      case TextOperator ignored -> false;
      case HasAncestorOperator ignored -> false;
      case HasRootOperator ignored -> false;
    };
  }

  static Optional<DrillSidewaysInfo> buildDrillSidewaysInfo(
      Operator operator, Map<String, FacetDefinition> facetDefinitions) {
    // if operator doesn't contain doesNotAffect, create and run a non-drill sideways query
    if (!containsDoesNotAffect(operator)) {
      return Optional.empty();
    }

    DrillSidewaysInfo info =
        DrillSidewaysInfoBuilder.buildFacetOperators(operator, facetDefinitions);

    return info.optimizationStatus() == DrillSidewaysInfo.QueryOptimizationStatus.NON_DRILL_SIDEWAYS
        ? Optional.empty()
        : Optional.of(info);
  }

  private static FacetCollector create(
      Operator operator, Map<String, FacetDefinition> facetDefinitions) {

    Optional<DrillSidewaysInfo> drillSidewaysInfo =
        buildDrillSidewaysInfo(operator, facetDefinitions);

    return new FacetCollector(operator, facetDefinitions, drillSidewaysInfo);
  }

  /** Preserve required selection groups when removing each facet’s designated occurrences. */
  public FacetCollector withGenericDrillSideways() {
    return withGenericDrillSideways(false);
  }

  public FacetCollector withGenericDrillSideways(boolean explain) {
    var info = this.drillSidewaysInfo.orElseThrow();
    var selections = new FacetSelectionGroups(this.facetDefinitions, explain);
    var hit = selections.group(this.operator);
    Predicate<Operator> removeCompound =
        info.optimizationStatus() == DrillSidewaysInfo.QueryOptimizationStatus.OPTIMIZABLE
            ? ignored -> true
            : selections::isSelectedCompound;
    if (hit instanceof CompoundOperator c
        && c.score().equals(Score.defaultScore())
        && c.doesNotAffect().orElse(List.of()).isEmpty()
        && c.filter().operators().size() + c.must().operators().size() >= 3) {
      var compact = requiredClausePlan(c, removeCompound, selections.rewrittenSources());
      if (compact.isPresent()) {
        return compact.get();
      }
    }
    var exclusions = new HashMap<String, List<Integer>>();
    indexExclusions(hit, exclusions, new HashSet<>(), removeCompound, 0);
    var projections = new HashMap<List<Integer>, Optional<Operator>>();
    projections.put(List.of(), Optional.of(hit));
    Map<String, Optional<Operator>> operators = new HashMap<>();
    for (String facet : this.facetDefinitions.keySet()) {
      QueryCancellation.check();
      var occurrences = exclusions.getOrDefault(facet, List.of());
      operators.put(
          facet,
          projections.computeIfAbsent(
              occurrences,
              ignored ->
                  GenericDrillSidewaysFacetOperatorBuilder.project(hit, facet, removeCompound)));
    }
    return new FacetCollector(
        hit,
        this.facetDefinitions,
        Optional.of(
            new DrillSidewaysInfo(
                operators,
                DrillSidewaysInfo.QueryOptimizationStatus.GENERIC,
                Optional.empty(),
                Optional.empty(),
                selections.rewrittenSources())));
  }

  // With at least two surviving required clauses every child is compiled in the same sibling
  // context.
  // Keep the exclusions by occurrence so duplicate equal predicates remain distinguishable.
  private Optional<FacetCollector> requiredClausePlan(
      CompoundOperator hit,
      Predicate<Operator> removeCompound,
      Map<Operator, Operator> rewrittenSources) {
    for (var residual : List.of(hit.should(), hit.mustNot())) {
      if (residual.operators().stream()
          .anyMatch(op -> !exclusionEffects(op, removeCompound).isEmpty())) {
        return Optional.empty();
      }
    }
    var excluded = new HashMap<String, List<Integer>>();
    var filters = new ArrayList<Operator>(hit.filter().operators());
    filters.addAll(hit.must().operators());
    for (int i = 0; i < filters.size(); i++) {
      QueryCancellation.check();
      var child = filters.get(i);
      var changes = exclusionEffects(child, removeCompound);
      if (changes.containsValue(false)) {
        return Optional.empty();
      }
      for (String name : changes.keySet()) {
        excluded.computeIfAbsent(name, ignored -> new ArrayList<>()).add(i);
      }
    }
    if (excluded.size() < 2
        || excluded.values().stream().anyMatch(v -> filters.size() - v.size() < 2)) {
      return Optional.empty();
    }
    excluded.replaceAll((name, positions) -> List.copyOf(positions));
    // Resolve only when the compiled conjunction cannot be projected directly. Several
    // names can share one immutable fallback tree within this opening.
    Map<String, Optional<Operator>> operators =
        Maps.asMap(
            this.facetDefinitions.keySet(),
            name ->
                excluded.containsKey(name)
                    ? GenericDrillSidewaysFacetOperatorBuilder.project(hit, name, removeCompound)
                    : Optional.of(hit));
    return Optional.of(
        new FacetCollector(
            hit,
            this.facetDefinitions,
            Optional.of(
                new DrillSidewaysInfo(
                    operators,
                    DrillSidewaysInfo.QueryOptimizationStatus.GENERIC,
                    Optional.empty(),
                    Optional.of(Map.copyOf(excluded)),
                    rewrittenSources))));
  }

  // Projection drops an empty compound or embedded join. A facet that drops every arm of a
  // selection group can therefore omit its single compiled clause from the shared conjunction.
  private static Map<String, Boolean> exclusionEffects(
      Operator node, Predicate<Operator> removeCompound) {
    QueryCancellation.check();
    var effects = new HashMap<String, Boolean>();
    if (node instanceof EmbeddedDocumentOperator embedded) {
      return exclusionEffects(embedded.operator(), removeCompound);
    }
    if (node instanceof CompoundOperator compound) {
      var removedChildren = new HashMap<String, Integer>();
      var children = compound.getOperators().iterator();
      @Var int count = 0;
      while (children.hasNext()) {
        exclusionEffects(children.next(), removeCompound)
            .forEach(
                (facet, removed) -> removedChildren.merge(facet, removed ? 1 : 0, Integer::sum));
        count++;
      }
      for (var entry : removedChildren.entrySet()) {
        effects.put(entry.getKey(), entry.getValue() == count);
      }
    }
    for (String name : effectiveExclusions(node, removeCompound)) {
      effects.put(name, true);
    }
    return effects;
  }

  static Optional<List<String>> excludedFacets(Operator operator) {
    return switch (operator) {
      case CompoundOperator compound -> compound.doesNotAffect();
      case EqualsOperator equals -> equals.doesNotAffect();
      case InOperator in -> in.doesNotAffect();
      case RangeOperator range -> range.doesNotAffect();
      default -> Optional.empty();
    };
  }

  private static List<String> effectiveExclusions(
      Operator node, Predicate<Operator> removeCompound) {
    return node instanceof CompoundOperator && !removeCompound.test(node)
        ? List.of()
        : excludedFacets(node).orElse(List.of());
  }

  // A removed ancestor already owns all descendant occurrences. Duplicate names and
  // redundant nested annotations must share the same auxiliary search predicate.
  private static int indexExclusions(
      Operator operator,
      Map<String, List<Integer>> exclusions,
      Set<String> ancestors,
      Predicate<Operator> removeCompound,
      int ordinal) {
    QueryCancellation.check();
    var added = new ArrayList<String>();
    for (String name : effectiveExclusions(operator, removeCompound)) {
      if (ancestors.add(name)) {
        added.add(name);
        exclusions.computeIfAbsent(name, ignored -> new ArrayList<>()).add(ordinal);
      }
    }
    @Var int next = ordinal + 1;
    if (operator instanceof EmbeddedDocumentOperator embedded) {
      next = indexExclusions(embedded.operator(), exclusions, ancestors, removeCompound, next);
    } else if (operator instanceof CompoundOperator compound) {
      for (var clause :
          List.of(compound.filter(), compound.must(), compound.mustNot(), compound.should())) {
        for (var child : clause.operators()) {
          next = indexExclusions(child, exclusions, ancestors, removeCompound, next);
        }
      }
    }
    added.forEach(ancestors::remove);
    return next;
  }

  /** Rebuild derived facet predicates after internal query planning. */
  public FacetCollector withOperator(Operator operator) {
    return create(operator, this.facetDefinitions);
  }

  /** Deserializes collector from a BSON. */
  public static FacetCollector fromBson(DocumentParser parser) throws BsonParseException {
    return FacetCollector.create(
        parser.getField(Fields.OPERATOR).unwrap(), parser.getField(Fields.FACETS).unwrap());
  }

  @Override
  public BsonValue collectorToBson() {
    return BsonDocumentBuilder.builder()
        .fieldOmitDefaultValue(Fields.OPERATOR, this.operator)
        .field(Fields.FACETS_10K, this.facetDefinitions)
        .build();
  }

  /**
   * Deserializes collector from BSON with 10k limits when {@link
   * com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags#ENABLE_10K_BUCKET_LIMIT} is on (string
   * {@code numBuckets} and number/date {@code boundaries}).
   */
  public static FacetCollector fromBson10kAllowed(DocumentParser parser) throws BsonParseException {
    return FacetCollector.create(
        parser.getField(Fields.OPERATOR).unwrap(), parser.getField(Fields.FACETS_10K).unwrap());
  }

  /** Encodes this collector to BSON (same as collectorToBson; used for FACET_10K_ALLOWED field). */
  public BsonValue collectorToBson10kAllowed() {
    return collectorToBson();
  }

  /**
   * Returns total requested facet buckets across all facets in this collector (for {@code
   * totalFacetBucketsPerQuery} metrics): string {@code numBuckets} plus {@code boundaries.size() -
   * 1} for each number/date facet.
   *
   * <p>Emitting the metric is gated by {@link
   * com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags#ENABLE_TOTAL_FACET_BUCKETS} (wired
   * through {@link com.xgen.mongot.index.MeteredSearchIndexReader} into {@link
   * com.xgen.mongot.index.IndexMetricsUpdater.QueryingMetricsUpdater
   * #recordTotalFacetBucketsIfApplicable}, which records {@code totalFacetBucketsPerQuery} when
   * this sum is positive).
   */
  public int getTotalRequestedFacetBuckets() {
    @Var int total = 0;
    for (FacetDefinition def : this.facetDefinitions.values()) {
      total += requestedBucketCount(def);
    }
    return total;
  }

  /**
   * The requested bucket count of one grouping. Shared with the search-aggregation shape metrics
   * ({@code aggregationRequestedBucketsPerQuery}), which group by the same payload, so both metrics
   * count a grouping the same way.
   */
  public static int requestedBucketCount(FacetDefinition def) {
    return switch (def) {
      case FacetDefinition.StringFacetDefinition stringFacet -> stringFacet.numBuckets();
      case FacetDefinition.NumericFacetDefinition numericFacet ->
          numericFacet.boundaries().size() - 1;
      case FacetDefinition.DateFacetDefinition dateFacet -> dateFacet.boundaries().size() - 1;
    };
  }

  /** Returns facet definitions of the given type. */
  public Map<FacetDefinition.Type, Map<String, FacetDefinition>> getFacetDefinitionsByType() {
    Map<FacetDefinition.Type, Map<String, FacetDefinition>> result = new HashMap<>();
    Arrays.stream(FacetDefinition.Type.values()).forEach(type -> result.put(type, new HashMap<>()));
    this.facetDefinitions.forEach(
        (key, value) -> {
          FacetDefinition.Type type = value.getType();
          result.get(type).put(key, value);
        });
    return result;
  }

  @Override
  public Type getType() {
    return Type.FACET;
  }

  @Override
  public Optional<Operator> getOperator() {
    return Optional.of(this.operator);
  }
}
