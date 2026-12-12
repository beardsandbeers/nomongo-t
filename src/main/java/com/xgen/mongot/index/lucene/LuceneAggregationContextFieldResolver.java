package com.xgen.mongot.index.lucene;

import com.xgen.mongot.index.definition.FieldDefinition;
import com.xgen.mongot.index.definition.NumberFieldDefinition;
import com.xgen.mongot.index.definition.NumericFieldDefinition;
import com.xgen.mongot.index.definition.NumericFieldOptions.Representation;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.aggregation.AggregationFieldResolver;
import com.xgen.mongot.index.query.aggregation.MetricFieldPaths;
import com.xgen.mongot.index.query.aggregation.ResolvedNumericMetricField;
import com.xgen.mongot.index.query.aggregation.ResolvedTokenField;
import com.xgen.mongot.index.query.aggregation.TopAggregationSpec;
import com.xgen.mongot.index.query.collectors.FacetDefinition.BoundaryFacetDefinition;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.FieldPath;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Single entry point for resolving search-aggregation fields through a {@link LuceneFacetContext}.
 *
 * <p>Centralizes field-definition lookup, Lucene field naming, and boundary facet typing so callers
 * (metric resolution, boundary spec building, etc.) do not reach into {@link LuceneFacetContext}
 * directly.
 */
public final class LuceneAggregationContextFieldResolver implements AggregationFieldResolver {

  private final LuceneFacetContext facetContext;
  private final Optional<FieldPath> scope;
  private final Map<FieldPath, ResolvedNumericMetricField> numericFields;
  private final Map<FieldPath, ResolvedTokenField> tokenFields;

  public LuceneAggregationContextFieldResolver(LuceneFacetContext facetContext) {
    this(facetContext, Optional.empty());
  }

  LuceneAggregationContextFieldResolver(
      LuceneFacetContext facetContext, Optional<FieldPath> scope) {
    this(facetContext, scope, Map.of(), Map.of());
  }

  private LuceneAggregationContextFieldResolver(
      LuceneFacetContext facetContext,
      Optional<FieldPath> scope,
      Map<FieldPath, ResolvedNumericMetricField> numericFields,
      Map<FieldPath, ResolvedTokenField> tokenFields) {
    this.facetContext = facetContext;
    this.scope = scope;
    this.numericFields = numericFields;
    this.tokenFields = tokenFields;
  }

  @Override
  public Optional<FieldPath> returnScope() {
    return this.scope;
  }

  @Override
  public boolean usesExactNumericOrder(FieldPath path) {
    return this.facetContext.getFieldDefinitionResolver().usesExactNumericOrder(path, this.scope);
  }

  public FieldDefinition getFieldDefinition(FieldPath path, Optional<FieldPath> returnScope)
      throws InvalidQueryException {
    return this.facetContext
        .getFieldDefinitionResolver()
        .getFieldDefinition(path, returnScope)
        .orElseThrow(
            () ->
                new InvalidQueryException(
                    String.format(
                        "Cannot facet on field \"%s\" \"%s\" because it was not indexed.",
                        path, returnScope.map(FieldPath::toString).orElse(""))));
  }

  /**
   * Resolves the Lucene doc-values type backing a boundary grouping field.
   *
   * <p>Grouping fields search aggregation cannot read are rejected up front by {@link
   * com.xgen.mongot.index.query.collectors.AggregationValidator#validateAggregationQuery}, so this
   * only resolves the type.
   */
  public FieldName.TypeField getBoundaryFacetFieldType(
      BoundaryFacetDefinition<?> facetDefinition, Optional<FieldPath> returnScope)
      throws InvalidQueryException {
    return this.facetContext.getBoundaryFacetFieldType(facetDefinition, returnScope);
  }

  /**
   * Resolves all metric field paths referenced by the given spec tree for Lucene execution.
   *
   * <p>Call before Lucene execution so invalid queries surface as {@link InvalidQueryException}.
   */
  public LuceneAggregationContextFieldResolver withResolvedFields(
      TopAggregationSpec rootSpec, boolean returnStoredSource) throws InvalidQueryException {
    // Collected paths are de-duplicated: the same path referenced from different branches of the
    // spec tree resolves identically, so one entry serves all of them. The put-returns-null checks
    // guard that invariant against a collector regression.
    Set<FieldPath> numericPaths = MetricFieldPaths.collectNumeric(rootSpec);
    Map<FieldPath, ResolvedNumericMetricField> numeric = new LinkedHashMap<>();
    for (FieldPath path : numericPaths) {
      Check.checkState(
          numeric.put(path, resolveNumericMetricField(path, this.scope)) == null,
          "Numeric metric paths must be resolved at most once");
    }
    Set<FieldPath> tokenPaths = MetricFieldPaths.collectToken(rootSpec);
    Map<FieldPath, ResolvedTokenField> token = new LinkedHashMap<>();
    for (FieldPath path : tokenPaths) {
      Check.checkState(
          token.put(path, resolveTokenMetricField(path, this.scope, returnStoredSource)) == null,
          "Token metric paths must be resolved at most once");
    }
    return new LuceneAggregationContextFieldResolver(
        this.facetContext,
        this.scope,
        Collections.unmodifiableMap(numeric),
        Collections.unmodifiableMap(token));
  }

  /** Resolves a numeric metric path to its Lucene doc-values field and representation. */
  public ResolvedNumericMetricField resolveNumericMetricField(
      FieldPath path, Optional<FieldPath> returnScope) throws InvalidQueryException {
    NumericFieldDefinition numberFieldDef = getNumberFieldDefinition(path, returnScope);
    FieldName.TypeField typeField = getNumericTypeField(numberFieldDef);
    return new ResolvedNumericMetricField(
        typeField.getLuceneFieldName(path, returnScope),
        numberFieldDef.options().representation(),
        this.facetContext
                .getFieldDefinitionResolver()
                .hasBothNumericRepresentations(path, returnScope)
            ? Optional.of(
                (typeField == FieldName.TypeField.NUMBER_INT64_V2
                        ? FieldName.TypeField.NUMBER_DOUBLE_V2
                        : FieldName.TypeField.NUMBER_INT64_V2)
                    .getLuceneFieldName(path, returnScope))
            : Optional.empty());
  }

  /**
   * Resolves a token-valued metric path to the source its value is read from.
   *
   * <p>Stored source is preferred when the query asked for it and the path is covered, since it
   * reads back exactly what was indexed. Otherwise the value comes from the path's doc-values
   * columns, which cost no stored-fields fetch but carry the fidelity limits documented on {@code
   * DocValuesFieldReader}. A path neither source can serve is rejected.
   *
   * @param returnStoredSource the query's {@code returnStoredSource}
   */
  public ResolvedTokenField resolveTokenMetricField(
      FieldPath path, Optional<FieldPath> returnScope, boolean returnStoredSource)
      throws InvalidQueryException {
    // TODO(CLOUDP-426510): support token-valued aggregation over embedded documents.
    if (returnScope.isPresent()) {
      throw new InvalidQueryException(
          "Token aggregation over embedded documents is not supported.");
    }

    boolean storedSourceCovers =
        this.facetContext
            .getFieldDefinitionResolver()
            .indexDefinition
            .getStoredSource()
            .isStored(path);

    if (returnStoredSource && storedSourceCovers) {
      return new ResolvedTokenField.FromStoredSource(path);
    }

    Set<FieldName.TypeField> docValuesTypes = readableDocValuesTypes(path, returnScope);
    if (!docValuesTypes.isEmpty()) {
      return new ResolvedTokenField.FromDocValues(path, docValuesTypes);
    }

    // Neither source can serve the path. Which remedy to name depends on why: a path the index does
    // store is only unreachable because the query did not ask for stored source.
    throw new InvalidQueryException(
        storedSourceCovers
            ? String.format(
                "Cannot use a token-valued aggregation on field \"%s\" because it is indexed with"
                    + " no type search aggregation can read from doc values. Set"
                    + " \"returnStoredSource\" to read it from the index's storedSource instead.",
                path)
            : String.format(
                "Cannot use a token-valued aggregation on field \"%s\" because it is indexed with"
                    + " no type search aggregation can read from doc values, and it is not covered"
                    + " by the index's storedSource.",
                path));
  }

  /**
   * The BSON types a token-valued metric can read {@code path} back as from doc values.
   *
   * <p>Derived from the index definition rather than a live reader, so every shard resolves a path
   * to the same set; a segment whose documents never carried one of these types simply has no
   * column for it. Only the types {@code DocValuesFieldReader} can decode are included, so an empty
   * result means doc values cannot serve the path at all.
   *
   * <p>{@code NULL} is always included: a null at an indexed path writes the null column whatever
   * the field's declared types are.
   */
  private Set<FieldName.TypeField> readableDocValuesTypes(
      FieldPath path, Optional<FieldPath> returnScope) throws InvalidQueryException {
    var resolver = this.facetContext.getFieldDefinitionResolver();
    boolean supportsObjectIdAndBooleanDocValues =
        this.facetContext
            .getFieldDefinitionResolver()
            .getIndexCapabilities()
            .supportsObjectIdAndBooleanDocValues();

    EnumSet<FieldName.TypeField> types = EnumSet.of(FieldName.TypeField.NULL);
    if (resolver
        .getQueryFieldDefinition(path, returnScope, FieldDefinition::tokenFieldDefinition)
        .isPresent()) {
      types.add(FieldName.TypeField.TOKEN);
    }
    if (resolver
        .getQueryFieldDefinition(path, returnScope, FieldDefinition::dateFieldDefinition)
        .isPresent()) {
      types.add(FieldName.TypeField.DATE_V2);
    }
    if (resolver
        .getQueryFieldDefinition(path, returnScope, FieldDefinition::uuidFieldDefinition)
        .isPresent()) {
      types.add(FieldName.TypeField.UUID);
    }
    for (var representation : Representation.values()) {
      resolver
          .getQueryFieldDefinition(
              path,
              returnScope,
              field ->
                  field
                      .numberFieldDefinition()
                      .filter(number -> number.options().representation() == representation))
          .map(LuceneAggregationContextFieldResolver::getNumericTypeField)
          .ifPresent(types::add);
    }
    if (resolver
            .getQueryFieldDefinition(path, returnScope, FieldDefinition::booleanFieldDefinition)
            .isPresent()
        && supportsObjectIdAndBooleanDocValues) {
      types.add(FieldName.TypeField.BOOLEAN);
    }
    if (resolver
            .getQueryFieldDefinition(path, returnScope, FieldDefinition::objectIdFieldDefinition)
            .isPresent()
        && supportsObjectIdAndBooleanDocValues) {
      types.add(FieldName.TypeField.OBJECT_ID);
    }

    // An omitted modern number remains eligible for metrics. Its NULL column is enough to
    // preserve missing-value behavior when no other readable type survived the export.
    return types.size() == 1 && !resolver.hasEmptyNumericPath(path, returnScope)
        ? Set.of()
        : Set.copyOf(types);
  }

  @Override
  public ResolvedNumericMetricField resolveNumeric(FieldPath path) {
    return Optional.ofNullable(this.numericFields.get(path))
        .orElseThrow(() -> new IllegalStateException("Unresolved numeric metric path: " + path));
  }

  @Override
  public ResolvedTokenField resolveToken(FieldPath path) {
    return Optional.ofNullable(this.tokenFields.get(path))
        .orElseThrow(() -> new IllegalStateException("Unresolved token metric path: " + path));
  }

  private NumericFieldDefinition getNumberFieldDefinition(
      FieldPath path, Optional<FieldPath> returnScope) throws InvalidQueryException {
    // TODO(CLOUDP-426510): support numeric aggregation over embedded documents.
    if (returnScope.isPresent()) {
      throw new InvalidQueryException(
          "Numeric aggregation over embedded documents is not supported.");
    }

    var resolver = this.facetContext.getFieldDefinitionResolver();
    if (resolver.hasEmptyNumericPath(path, returnScope)) {
      // Static replay has a real legacy grouping column and no modern metric column. Its
      // representation selects an absent V2 column, yielding ordinary empty numeric DocValues.
      return resolver
          .getQueryFieldDefinition(path, returnScope, FieldDefinition::numberFacetFieldDefinition)
          .orElseThrow();
    }
    var numberFieldDef =
        this.facetContext
            .getFieldDefinitionResolver()
            .getQueryFieldDefinition(path, returnScope, FieldDefinition::numberFieldDefinition);

    if (numberFieldDef.isEmpty()) {
      throwFieldNotIndexed(path.toString(), "number", returnScope);
    }
    return numberFieldDef.get();
  }

  /**
   * Maps a {@link NumberFieldDefinition} to its Lucene doc-values type for search aggregation.
   *
   * <p>Numeric metrics read the V2 values for the requested representation, including an empty
   * column for a modern {@link NumberFieldDefinition} omitted from a static export.
   */
  static FieldName.TypeField getNumericTypeField(NumericFieldDefinition numberFieldDef) {
    return switch (numberFieldDef.options().representation()) {
      case DOUBLE -> FieldName.TypeField.NUMBER_DOUBLE_V2;
      case INT64 -> FieldName.TypeField.NUMBER_INT64_V2;
    };
  }

  private static void throwFieldNotIndexed(
      String path, String fieldType, Optional<FieldPath> returnScope) throws InvalidQueryException {
    String returnScopeSubstring =
        returnScope.map(scope -> String.format("at returnScope %s", scope)).orElse("");
    throw new InvalidQueryException(
        String.format(
            "Cannot facet on field \"%s\" \"%s\" because it was not indexed as a \"%s\" field.",
            path, returnScopeSubstring, fieldType));
  }
}
