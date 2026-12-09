package com.xgen.mongot.index.lucene.query.context;

import com.google.common.collect.ImmutableSet;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.analyzer.AnalyzerMeta;
import com.xgen.mongot.index.analyzer.AnalyzerRegistry;
import com.xgen.mongot.index.analyzer.wrapper.QueryAnalyzerWrapper;
import com.xgen.mongot.index.definition.AutocompleteFieldDefinition;
import com.xgen.mongot.index.definition.BooleanFieldDefinition;
import com.xgen.mongot.index.definition.DateFieldDefinition;
import com.xgen.mongot.index.definition.EmbeddedDocumentsFieldDefinition;
import com.xgen.mongot.index.definition.FieldDefinition;
import com.xgen.mongot.index.definition.NumberFieldDefinition;
import com.xgen.mongot.index.definition.NumericFieldOptions;
import com.xgen.mongot.index.definition.ObjectIdFieldDefinition;
import com.xgen.mongot.index.definition.SearchFieldDefinitionResolver;
import com.xgen.mongot.index.definition.SortableDateBetaV1FieldDefinition;
import com.xgen.mongot.index.definition.SortableNumberBetaV1FieldDefinition;
import com.xgen.mongot.index.definition.SortableStringBetaV1FieldDefinition;
import com.xgen.mongot.index.definition.TokenFieldDefinition;
import com.xgen.mongot.index.definition.UuidFieldDefinition;
import com.xgen.mongot.index.definition.VectorAutoEmbedFieldSpecification;
import com.xgen.mongot.index.definition.VectorDimensions;
import com.xgen.mongot.index.definition.VectorFieldSpecification;
import com.xgen.mongot.index.definition.VectorSimilarity;
import com.xgen.mongot.index.definition.quantization.VectorAutoEmbedQuantization;
import com.xgen.mongot.index.definition.quantization.VectorQuantization;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.util.SafeQueryBuilder;
import com.xgen.mongot.index.path.string.StringFieldPath;
import com.xgen.mongot.index.path.string.StringMultiFieldPath;
import com.xgen.mongot.index.path.string.StringPath;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.SearchQueryTimeMappingChecks;
import com.xgen.mongot.index.query.sort.Sort;
import com.xgen.mongot.index.synonym.SynonymMapping;
import com.xgen.mongot.index.synonym.SynonymMappingException;
import com.xgen.mongot.index.synonym.SynonymRegistry;
import com.xgen.mongot.index.version.IndexCapabilities;
import com.xgen.mongot.util.FieldPath;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.apache.lucene.analysis.Analyzer;

public class SearchQueryFactoryContext implements QueryFactoryContext {

  private final AnalyzerRegistry analyzerRegistry;
  private final QueryAnalyzerWrapper analyzer;
  private final SearchFieldDefinitionResolver fieldDefinitionResolver;
  private final SynonymRegistry synonymRegistry;
  private final SearchQueryTimeMappingChecks queryTimeMappingChecks;
  private final IndexMetricsUpdater.QueryingMetricsUpdater metrics;
  private final FeatureFlags featureFlags;

  public SearchQueryFactoryContext(
      AnalyzerRegistry analyzerRegistry,
      QueryAnalyzerWrapper analyzer,
      SearchFieldDefinitionResolver fieldDefinitionResolver,
      SynonymRegistry synonymRegistry,
      IndexMetricsUpdater.QueryingMetricsUpdater metrics,
      FeatureFlags featureFlags) {
    this.analyzerRegistry = analyzerRegistry;
    this.analyzer = analyzer;
    this.fieldDefinitionResolver = fieldDefinitionResolver;
    this.synonymRegistry = synonymRegistry;
    this.queryTimeMappingChecks = new SearchQueryTimeMappingChecks(fieldDefinitionResolver);
    this.metrics = metrics;
    this.featureFlags = featureFlags;
  }

  public SafeQueryBuilder safeQueryBuilder(StringPath stringPath, Optional<FieldPath> embeddedRoot)
      throws InvalidQueryException {
    return new SafeQueryBuilder(getAnalyzer(stringPath, embeddedRoot));
  }

  public SafeQueryBuilder synonymQueryBuilder(
      StringPath stringPath, Optional<FieldPath> embeddedRoot, String synonymMappingName)
      throws InvalidQueryException {
    return synonymQueryBuilder(stringPath, embeddedRoot, synonymMappingName, Optional.empty());
  }

  public SafeQueryBuilder synonymQueryBuilder(
      StringPath stringPath,
      Optional<FieldPath> embeddedRoot,
      String synonymMappingName,
      Optional<SynonymRegistry.Lookup> lookup)
      throws InvalidQueryException {
    return SafeQueryBuilder.createSynonymsQueryBuilder(
        getSynonymAnalyzer(synonymMappingName, stringPath, embeddedRoot, lookup));
  }

  public Optional<AutocompleteFieldDefinition> getAutocompleteDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, embeddedRoot, FieldDefinition::autocompleteFieldDefinition);
  }

  public Optional<BooleanFieldDefinition> getBooleanFieldDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, embeddedRoot, FieldDefinition::booleanFieldDefinition);
  }

  public Optional<DateFieldDefinition> getDateFieldDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, embeddedRoot, FieldDefinition::dateFieldDefinition);
  }

  public Optional<NumberFieldDefinition> getNumericFieldDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, embeddedRoot, FieldDefinition::numberFieldDefinition);
  }

  public Optional<ObjectIdFieldDefinition> getObjectIdFieldDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, embeddedRoot, FieldDefinition::objectIdFieldDefinition);
  }

  public Optional<TokenFieldDefinition> getTokenFieldDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, embeddedRoot, FieldDefinition::tokenFieldDefinition);
  }

  public Optional<SortableDateBetaV1FieldDefinition> getSortableDateFieldDefinition(
      FieldPath path) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, Optional.empty(), FieldDefinition::sortableDateBetaV1FieldDefinition);
  }

  public Optional<SortableNumberBetaV1FieldDefinition> getSortableNumberFieldDefinition(
      FieldPath path) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, Optional.empty(), FieldDefinition::sortableNumberBetaV1FieldDefinition);
  }

  public Optional<SortableStringBetaV1FieldDefinition> getSortableStringFieldDefinition(
      FieldPath path) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, Optional.empty(), FieldDefinition::sortableStringBetaV1FieldDefinition);
  }

  public Optional<UuidFieldDefinition> getUuidFieldDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(
        path, embeddedRoot, FieldDefinition::uuidFieldDefinition);
  }

  public Optional<EmbeddedDocumentsFieldDefinition> getEmbeddedDocumentsFieldDefinition(
      FieldPath path) {
    return this.fieldDefinitionResolver.getEmbeddedDocumentsFieldDefinition(path);
  }

  /**
   * This {@link Analyzer} can be applied to any valid Lucene field. Attempting to apply this
   * analyzer on a multi field that doesn't exist will throw an Exception.
   */
  public Analyzer getAnalyzer(StringPath stringPath, Optional<FieldPath> embeddedRoot)
      throws InvalidQueryException {
    if (stringPath.isMultiField()) {
      this.analyzer.validateMultiPath(stringPath.asMultiField(), embeddedRoot);
    }
    return this.analyzer;
  }

  /**
   * No validation needed to get an analyzer to be used with token fields. Use {@link
   * SearchQueryFactoryContext#getAnalyzer(StringPath, Optional)} to safely get the analyzer for
   * string and multi-string fields.
   */
  @Override
  public Analyzer getTokenFieldAnalyzer() {
    return this.analyzer;
  }

  @Override
  public VectorSimilarity getIndexedVectorSimilarityFunction(
      FieldPath fieldPath, Optional<FieldPath> embeddedRoot) throws InvalidQueryException {

    Optional<VectorSimilarity> vectorSimilarity =
        this.fieldDefinitionResolver
            .getVectorFieldSpecification(fieldPath, embeddedRoot)
            .map(VectorFieldSpecification::similarity)
            .or(
                () ->
                    this.fieldDefinitionResolver
                        .getTypeSetVectorRule(fieldPath, embeddedRoot)
                        .map(rule -> rule.similarity()));

    if (vectorSimilarity.isEmpty()) {
      throw new InvalidQueryException(
          String.format("%s is not indexed as a vector field", fieldPath));
    }

    return vectorSimilarity.get();
  }

  @Override
  public VectorQuantization getIndexedQuantization(
      FieldPath fieldPath, Optional<FieldPath> embeddedRoot) {
    return this.fieldDefinitionResolver
        .getVectorFieldSpecification(fieldPath, embeddedRoot)
        .map(VectorFieldSpecification::quantization)
        .or(
            () ->
                this.fieldDefinitionResolver
                    .getTypeSetVectorRule(fieldPath, embeddedRoot)
                    .map(rule -> rule.quantization()))
        .orElse(VectorQuantization.NONE);
  }

  @Override
  public VectorField resolveVectorField(FieldPath path, Optional<FieldPath> root, int dimensions)
      throws InvalidQueryException {
    var rule = this.fieldDefinitionResolver.getTypeSetVectorRule(path, root);
    if (rule.isEmpty()) {
      return QueryFactoryContext.super.resolveVectorField(path, root, dimensions);
    }
    var configured = rule.get();
    var binding = this.fieldDefinitionResolver.vectorDimensions().binding(path.toString());
    var expected =
        configured.numDimensions().or(() -> binding.map(VectorDimensions.Binding::dimensions));
    if (expected.isPresent() && expected.get() != dimensions) {
      throw new InvalidQueryException(
          String.format(
              "vector field is indexed with %s dimensions but queried with %s",
              expected.get(), dimensions));
    }
    if (configured.resolve(() -> Optional.of(dimensions)).isEmpty()) {
      throw new InvalidQueryException("Query dimensions are incompatible with the vector mapping.");
    }
    return new VectorField(
        configured.similarity(), configured.quantization(), binding, expected.isEmpty());
  }

  @Override
  public Optional<VectorAutoEmbedQuantization> getAutoEmbedQuantization(FieldPath fieldPath) {
    Optional<VectorFieldSpecification> specification =
        this.fieldDefinitionResolver
            .getFieldDefinition(fieldPath, Optional.empty())
            .flatMap(FieldDefinition::vectorFieldSpecification);
    return specification.isPresent()
            && specification.get() instanceof VectorAutoEmbedFieldSpecification autoEmbed
        ? Optional.of(autoEmbed.autoEmbedQuantization())
        : Optional.empty();
  }

  /**
   * Gets all the Lucene field names associated with a given path, including those corresponding to
   * any multi analyzers.
   */
  public List<String> stringFields(
      StringPath path, Optional<FieldPath> root, boolean positionsOnly) {
    var ordinary = FieldName.getLuceneFieldNameForStringPath(path, root);
    var layouts = this.fieldDefinitionResolver.stringLayouts(path, root);
    if (layouts.size() < 2) {
      if (positionsOnly
          && this.fieldDefinitionResolver
              .getStringFieldDefinition(path, root)
              .filter(string -> !string.indexOptions().containsPositionInfo())
              .isPresent()) {
        return List.of();
      }
      return List.of(ordinary);
    }
    return layouts.stream()
        .filter(layout -> !positionsOnly || layout.options().containsPositionInfo())
        .map(layout -> FieldName.stringLayoutField(ordinary, layout.key()))
        .toList();
  }

  public List<String> getAllLuceneFieldNames(
      StringFieldPath stringFieldPath, Optional<FieldPath> embeddedRoot) {

    // All multis in this field, if any.
    var multiFieldNames =
        this.fieldDefinitionResolver
            .getQueryFieldDefinitions(stringFieldPath.getBaseFieldPath(), embeddedRoot)
            .stream()
            .flatMap(field -> field.stringFieldDefinition().stream())
            .flatMap(string -> string.multi().keySet().stream())
            .collect(ImmutableSet.toImmutableSet());

    List<String> luceneFieldNames = new ArrayList<>(multiFieldNames.size() + 1);
    luceneFieldNames.addAll(stringFields(stringFieldPath, embeddedRoot, false));

    // Get the analyzer to search each multi with.
    for (String multiName : multiFieldNames) {
      var pathForMulti = new StringMultiFieldPath(stringFieldPath.getBaseFieldPath(), multiName);
      luceneFieldNames.addAll(stringFields(pathForMulti, embeddedRoot, false));
    }

    return luceneFieldNames;
  }

  /**
   * Get the autocomplete analyzer used at index-time. Useful for normalizing query tokens; not to
   * be used to tokenize query text.
   */
  public Analyzer getAutocompleteIndexAnalyzer(AutocompleteFieldDefinition autocompleteField) {
    return this.analyzerRegistry.getAutocompleteAnalyzer(autocompleteField);
  }

  /**
   * Get the base analyzer used by the autocomplete analyzer for a field. Useful for tokenizing
   * query text.
   */
  public Analyzer getAutocompleteBaseAnalyzer(AutocompleteFieldDefinition autocompleteField) {
    return this.analyzerRegistry.getAnalyzer(autocompleteField.getAnalyzer());
  }

  public Analyzer getSynonymAnalyzer(
      String synonymMappingName, StringPath stringPath, Optional<FieldPath> embeddedRoot)
      throws InvalidQueryException {
    return getSynonymAnalyzer(synonymMappingName, stringPath, embeddedRoot, Optional.empty());
  }

  public Analyzer getSynonymAnalyzer(
      String synonymMappingName,
      StringPath stringPath,
      Optional<FieldPath> embeddedRoot,
      Optional<SynonymRegistry.Lookup> lookup)
      throws InvalidQueryException {
    SynonymMapping synonymMapping =
        InvalidQueryException.wrapIfThrows(
            () ->
                lookup.isPresent()
                    ? lookup.get().get(this.synonymRegistry, synonymMappingName)
                    : this.synonymRegistry.get(synonymMappingName),
            SynonymMappingException.class);

    String fieldAnalyzerName = getAnalyzerMeta(stringPath, embeddedRoot).getName();
    InvalidQueryException.validate(
        Objects.equals(synonymMapping.baseAnalyzerName, fieldAnalyzerName),
        "synonym mapping \"%s\" is only allowed with %s analyzer, "
            + "field %s is analyzed with %s analyzer",
        synonymMappingName,
        synonymMapping.baseAnalyzerName,
        stringPath,
        fieldAnalyzerName);

    return synonymMapping.analyzer;
  }

  public AnalyzerMeta getAnalyzerMeta(StringPath stringPath, Optional<FieldPath> embeddedRoot)
      throws InvalidQueryException {
    return this.analyzer.getAnalyzerMeta(stringPath, embeddedRoot);
  }

  @Override
  public boolean isIndexWithEmbeddedFields() {
    return this.fieldDefinitionResolver.indexDefinition.hasEmbeddedFields();
  }

  public IndexCapabilities getIndexCapabilities() {
    return this.fieldDefinitionResolver.getIndexCapabilities();
  }

  @Override
  public Optional<Sort> getIndexSort() {
    return this.fieldDefinitionResolver.indexDefinition.getSort();
  }

  @Override
  public SearchQueryTimeMappingChecks getQueryTimeMappingChecks() {
    return this.queryTimeMappingChecks;
  }

  @Override
  public SearchFieldDefinitionResolver getFieldDefinitionResolver() {
    return this.fieldDefinitionResolver;
  }

  @Override
  public FeatureFlags getFeatureFlags() {
    return this.featureFlags;
  }

  @Override
  public IndexMetricsUpdater.QueryingMetricsUpdater getMetrics() {
    return this.metrics;
  }

  public boolean usesExactNumericOrder(FieldPath path, Optional<FieldPath> root) {
    return this.fieldDefinitionResolver.usesExactNumericOrder(path, root);
  }

  public boolean readsBothNumericScoreColumns(FieldPath path, Optional<FieldPath> embeddedRoot) {
    return usesExactNumericOrder(path, embeddedRoot)
        && this.fieldDefinitionResolver.hasBothNumericRepresentations(path, embeddedRoot);
  }

  public Optional<NumericFieldOptions.Representation> getNumericRepresentation(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    return this.fieldDefinitionResolver
        .numericComparison(path, embeddedRoot)
        .flatMap(NumberFieldDefinition.Comparison::legacyScoreColumn)
        .or(
            () ->
                getNumericFieldDefinition(path, embeddedRoot)
                    .map(def -> def.options().representation()));
  }
}
