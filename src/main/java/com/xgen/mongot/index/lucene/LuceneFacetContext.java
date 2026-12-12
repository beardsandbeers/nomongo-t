package com.xgen.mongot.index.lucene;

import static com.xgen.mongot.util.Check.checkState;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.ImmutableLongArray;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.definition.DateFacetFieldDefinition;
import com.xgen.mongot.index.definition.DateFieldDefinition;
import com.xgen.mongot.index.definition.DatetimeFieldDefinition;
import com.xgen.mongot.index.definition.FacetableStringFieldDefinition;
import com.xgen.mongot.index.definition.FieldDefinition;
import com.xgen.mongot.index.definition.FieldTypeDefinition;
import com.xgen.mongot.index.definition.NumberFacetFieldDefinition;
import com.xgen.mongot.index.definition.NumberFacetFieldDefinition.Comparison;
import com.xgen.mongot.index.definition.NumberFieldDefinition;
import com.xgen.mongot.index.definition.NumericFieldDefinition;
import com.xgen.mongot.index.definition.NumericFieldOptions;
import com.xgen.mongot.index.definition.SearchFieldDefinitionResolver;
import com.xgen.mongot.index.definition.SearchIndexCapabilities;
import com.xgen.mongot.index.definition.StringFacetFieldDefinition;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.ReturnScope;
import com.xgen.mongot.index.query.aggregation.BoundaryEncoder;
import com.xgen.mongot.index.query.aggregation.NumericBucketOrdinals;
import com.xgen.mongot.index.query.collectors.AggregationFacetDefinition;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.index.query.collectors.FacetDefinition;
import com.xgen.mongot.index.query.operators.EmbeddedDocumentScope;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.CheckedStream;
import com.xgen.mongot.util.FieldPath;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import org.apache.lucene.facet.FacetsConfig;
import org.apache.lucene.facet.range.LongRange;
import org.bson.BsonNumber;
import org.bson.BsonValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LuceneFacetContext {
  private static final Logger logger = LoggerFactory.getLogger(LuceneFacetContext.class);

  private final SearchFieldDefinitionResolver fieldDefinitionResolver;
  private final SearchIndexCapabilities searchIndexCapabilities;
  private static final ImmutableList<FieldName.TypeField> v2Types =
      ImmutableList.of(FieldName.TypeField.NUMBER_INT64_V2, FieldName.TypeField.NUMBER_DOUBLE_V2);
  public static final FacetsConfig FACETS_CONFIG = new FacetsConfig();

  LuceneFacetContext(
      SearchFieldDefinitionResolver fieldDefinitionResolver,
      SearchIndexCapabilities searchIndexCapabilities) {
    this.fieldDefinitionResolver = fieldDefinitionResolver;
    this.searchIndexCapabilities = searchIndexCapabilities;
  }

  void validateQuery(FacetCollector collector, Optional<ReturnScope> returnScope)
      throws InvalidQueryException {
    // Combining a top-level returnScope with a per-facet embeddedDocument scope is not yet
    // supported: both drive the embedded roll-up, and reconciling them is out of scope for now.
    if (returnScope.isPresent()
        && collector.facetDefinitions().values().stream()
            .anyMatch(facet -> facet.embeddedDocument().isPresent())) {
      throw new InvalidQueryException(
          "embeddedDocument-scoped facets are not supported together with a top-level returnScope."
              + " Remove returnScope, or remove the embeddedDocument block from the facet.");
    }
    CheckedStream.from(collector.facetDefinitions().values())
        .forEachChecked(s -> this.validateDefinition(s, effectiveEmbeddedPath(s, returnScope)));
  }

  /**
   * The embedded path a facet is scoped to: its own inline {@code embeddedDocument.path} when
   * present (embeddedDocument-scoped facet), otherwise the query-level {@code returnScope} path.
   */
  private static Optional<FieldPath> effectiveEmbeddedPath(
      FacetDefinition definition, Optional<ReturnScope> returnScope) {
    return definition
        .embeddedDocument()
        .map(EmbeddedDocumentScope::path)
        .or(() -> returnScope.map(ReturnScope::path));
  }

  /**
   * Returns a field definition that can be faceted on, either {@link
   * com.xgen.mongot.index.definition.TokenFieldDefinition} or {@link StringFacetFieldDefinition}.
   * Defaults to StringFacet when both are present. The ability to facet over `token` was introduced
   * later, so users that have both fields defined will expect `StringFacet` to be used for
   * faceting.
   *
   * @param stringFacetDefinition the stringFacet definition from user's query
   * @return FacetableStringFieldDefinition from the Lucene index definition
   */
  FacetableStringFieldDefinition getStringFacetFieldDefinition(
      FacetDefinition.StringFacetDefinition stringFacetDefinition, Optional<FieldPath> returnScope)
      throws InvalidQueryException {
    FieldPath path = FieldPath.parse(stringFacetDefinition.path());
    Optional<FacetableStringFieldDefinition> stringFacetFieldDef =
        getFacetField(
            path,
            returnScope,
            field -> field.stringFacetFieldDefinition().map(Function.identity()));
    Optional<FacetableStringFieldDefinition> tokenFieldDef =
        getFacetField(
            path, returnScope, field -> field.tokenFieldDefinition().map(Function.identity()));

    if (returnScope.isPresent()) {
      // faceting using stringFacet field not supported in embedded documents
      if (tokenFieldDef.isEmpty()) {
        throwPathNotIndexedWithNumberOrDateFieldEmbedded(
            stringFacetDefinition, returnScope.get(), FieldTypeDefinition.Type.TOKEN);
      }
      return tokenFieldDef.get();
    }

    return stringFacetFieldDef
        .or(() -> tokenFieldDef)
        .orElseThrow(
            () ->
                new IllegalStateException(
                    path + " is neither a stringFacet nor token indexed for string faceting"));
  }

  Optional<String> tokenColumnForStringFacetAliases(
      FacetDefinition.StringFacetDefinition definition, Optional<FieldPath> root)
      throws InvalidQueryException {
    if (root.isPresent() || !definition.path().contains(".")) {
      return Optional.empty();
    }
    var path = FieldPath.parse(definition.path());
    var fields = this.fieldDefinitionResolver.getQueryFieldDefinitions(path, root);
    if (fields.stream().noneMatch(field -> field.stringFacetFieldDefinition().isPresent())
        || fields.stream()
            .noneMatch(
                field ->
                    field.stringFacetFieldDefinition().isEmpty()
                        && field.tokenFieldDefinition().isPresent())) {
      return Optional.empty();
    }
    @Var String column = FieldName.TypeField.TOKEN.getLuceneFieldName(path, root);
    if (this.fieldDefinitionResolver.needsTokenFacetAliasColumn(path)) {
      validateFacetAliasColumn(path);
      column = FieldName.facetAliasColumn(column);
    }
    return Optional.of(column);
  }

  String getBoundaryFacetPath(
      FacetDefinition.BoundaryFacetDefinition<? extends BsonValue> facetDefinition,
      Optional<FieldPath> returnScope)
      throws InvalidQueryException {
    FieldPath fieldPath = FieldPath.parse(facetDefinition.path());
    FieldName.TypeField type = getBoundaryFacetFieldType(facetDefinition, returnScope);
    return type.getLuceneFieldName(fieldPath, returnScope);
  }

  /** Returns the {@link FieldName.TypeField} for a boundary facet field (e.g. V2 number/date). */
  public FieldName.TypeField getBoundaryFacetFieldType(
      FacetDefinition.BoundaryFacetDefinition<? extends BsonValue> facetDefinition,
      Optional<FieldPath> returnScope)
      throws InvalidQueryException {
    switch (facetDefinition) {
      case FacetDefinition.NumericFacetDefinition numericFacetDefinition:
        NumericFieldDefinition numericTypeDef =
            getNumberFacetFieldDefinition(numericFacetDefinition, returnScope);
        var numericPath = FieldPath.parse(numericFacetDefinition.path());
        if (returnScope.isEmpty() && numericPath.isNested()) {
          // The merged query definition can pair one spelling's number with another spelling's
          // numberFacet. The writer selects the active column for each spelling separately.
          var spellings =
              rootNumericFacetTypes(
                  this.fieldDefinitionResolver.getQueryFieldDefinitions(
                      numericPath, Optional.empty()));
          if (spellings.size() == 1) {
            return spellings.iterator().next();
          }
        }

        if (numericTypeDef.options().representation()
            == NumericFieldOptions.Representation.DOUBLE) {
          return switch (numericTypeDef) {
            case NumberFacetFieldDefinition numberFacetFieldDefinition ->
                FieldName.TypeField.NUMBER_DOUBLE_FACET;
            case NumberFieldDefinition numberFacetFieldDefinition ->
                FieldName.TypeField.NUMBER_DOUBLE_V2;
          };
        } else {
          return switch (numericTypeDef) {
            case NumberFacetFieldDefinition numberFacetFieldDefinition -> {
              if (returnScope.isPresent()) {
                throwEmbeddedNumberDateV2NotSupported();
              }
              yield FieldName.TypeField.NUMBER_INT64_FACET;
            }
            case NumberFieldDefinition numberFacetFieldDefinition ->
                FieldName.TypeField.NUMBER_INT64_V2;
          };
        }
      case FacetDefinition.DateFacetDefinition dateFacetDefinition:
        DatetimeFieldDefinition dateTypeDef =
            dateFacetFieldDefinition(dateFacetDefinition, returnScope);
        return switch (dateTypeDef) {
          case DateFacetFieldDefinition dateFacetFieldDefinition -> FieldName.TypeField.DATE_FACET;
          case DateFieldDefinition dateFieldDefinition -> FieldName.TypeField.DATE_V2;
        };
    }
  }

  SearchFieldDefinitionResolver getFieldDefinitionResolver() {
    return this.fieldDefinitionResolver;
  }

  Optional<NumericBucketOrdinals> numericBucketOrdinals(
      FacetDefinition.BoundaryFacetDefinition<?> facet,
      Optional<FieldPath> root,
      FieldName.TypeField type) {
    if (facet instanceof FacetDefinition.NumericFacetDefinition numeric
        && v2Types.contains(type)
        && this.fieldDefinitionResolver.usesExactNumericBoundaries(
            FieldPath.parse(numeric.path()), root)) {
      return Optional.of(
          new NumericBucketOrdinals(FieldPath.parse(numeric.path()), root, numeric.boundaries()));
    }
    return Optional.empty();
  }

  Optional<NumericBucketOrdinals> aggregationBoundaryOrdinals(
      FacetDefinition.BoundaryFacetDefinition<?> facet,
      Optional<FieldPath> scope,
      Optional<FieldName.TypeField> aggregationType) {
    try {
      var primary = getBoundaryFacetFieldType(facet, scope);
      var columns = boundaryBucketOrdinals(facet, scope, primary);
      if (columns.isPresent() || aggregationType.filter(primary::equals).isPresent()) {
        return columns;
      }
      // A dual number mapping with different options writes both columns. The
      // ordinary facet reads the legacy column, including its own boundary encoding.
      return Optional.of(
          new NumericBucketOrdinals(
              List.of(boundaryColumn(facet, FieldPath.parse(facet.path()), primary, false))));
    } catch (InvalidQueryException e) {
      // LuceneAggregationPlanResolver unwraps checked errors from the registry callback.
      throw new IllegalStateException(e.getMessage(), e);
    }
  }

  void validateAggregationGroup(AggregationFacetDefinition facet, Optional<FieldPath> scope)
      throws InvalidQueryException {
    validateDefinition(facet.group(), scope);
    if (facet.group() instanceof FacetDefinition.StringFacetDefinition string
        && getStringFacetFieldDefinition(string, scope) instanceof StringFacetFieldDefinition) {
      // Legacy labels omit empty strings and use a different truncation limit even
      // when a co-indexed token has the identity normalizer.
      throw new InvalidQueryException(
          "Cannot aggregate on field \""
              + facet.path()
              + "\" because aggregation does not support legacy stringFacet labels. A stringFacet"
              + " mapping takes precedence over a token mapping on the same path.");
    }
    for (var child : facet.facets().values()) {
      validateAggregationGroup(child, scope);
    }
  }

  Optional<NumericBucketOrdinals> boundaryBucketOrdinals(
      FacetDefinition.BoundaryFacetDefinition<?> facet,
      Optional<FieldPath> root,
      FieldName.TypeField primary)
      throws InvalidQueryException {
    var path = FieldPath.parse(facet.path());
    var types = boundaryFacetTypes(facet.getType(), path, root, primary);
    boolean useAliasColumn =
        root.isEmpty()
            && path.isNested()
            && types.stream().anyMatch(type -> needsFacetAliasColumn(path, type));
    boolean numeric = facet instanceof FacetDefinition.NumericFacetDefinition;
    boolean exact = numeric && facetComparison(path, root, types) == Comparison.BSON;
    boolean hasLegacy = types.stream().anyMatch(type -> !v2Types.contains(type));
    if (numeric && root.isEmpty() && path.isNested()) {
      // numericBucketOrdinals derives exactness from the search policy and would ignore an
      // explicit facetComparison. A replay of a source that read several facet columns keeps
      // the source's per-column edge arithmetic.
      if (!useAliasColumn
          && !exact
          && types.size() == 1
          && !this.fieldDefinitionResolver.hasMultiColumnFacetPath(path)) {
        return Optional.empty();
      }
    } else if (!useAliasColumn && !(exact && hasLegacy) && (types.size() < 2 || !hasLegacy)) {
      return numericBucketOrdinals(facet, root, primary);
    }
    var columns = new ArrayList<NumericBucketOrdinals.Column>();
    for (var type : types) {
      columns.add(boundaryColumn(facet, path, type, exact));
    }
    return Optional.of(new NumericBucketOrdinals(columns));
  }

  private EnumSet<FieldName.TypeField> boundaryFacetTypes(
      FacetDefinition.Type facetType,
      FieldPath path,
      Optional<FieldPath> root,
      FieldName.TypeField primary) {
    if (root.isPresent() || !path.isNested()) {
      return EnumSet.of(primary);
    }
    // Each spelling contributes using the same precedence as a single-spelling mapping.
    var types = EnumSet.noneOf(FieldName.TypeField.class);
    for (var field : this.fieldDefinitionResolver.getQueryFieldDefinitions(path, root)) {
      if (facetType == FacetDefinition.Type.DATE) {
        if (field.dateFieldDefinition().isPresent()) {
          types.add(FieldName.TypeField.DATE_V2);
        } else if (field.dateFacetFieldDefinition().isPresent()) {
          types.add(FieldName.TypeField.DATE_FACET);
        }
      } else {
        activeNumericFacetType(field).ifPresent(types::add);
      }
    }

    return types.isEmpty() ? EnumSet.of(primary) : types;
  }

  /** Whether a root dotted numeric facet reads several columns or one shared by spellings. */
  boolean readsSeveralRootFacetColumns(FieldPath path) {
    var types =
        rootNumericFacetTypes(
            this.fieldDefinitionResolver.getQueryFieldDefinitions(path, Optional.empty()));
    return types.size() > 1 || types.stream().anyMatch(type -> needsFacetAliasColumn(path, type));
  }

  /**
   * Whether a root dotted numeric facet reads one column with direct range arithmetic when the
   * mapping does not list it in {@code multiColumnFacetPaths}.
   */
  boolean readsOneRootFacetColumnDirectly(FieldPath path) {
    var root = Optional.<FieldPath>empty();
    var types =
        rootNumericFacetTypes(this.fieldDefinitionResolver.getQueryFieldDefinitions(path, root));
    return types.size() == 1
        && types.stream().noneMatch(type -> needsFacetAliasColumn(path, type))
        && facetComparison(path, root, types) != Comparison.BSON;
  }

  private static boolean declaresFacetComparison(Collection<FieldDefinition> fields) {
    return fields.stream()
        .anyMatch(
            field ->
                field
                    .numberFacetFieldDefinition()
                    .flatMap(NumberFacetFieldDefinition::facetComparison)
                    .isPresent());
  }

  private static EnumSet<FieldName.TypeField> rootNumericFacetTypes(
      Collection<FieldDefinition> fields) {
    var types = EnumSet.noneOf(FieldName.TypeField.class);
    for (var field : fields) {
      activeNumericFacetType(field).ifPresent(types::add);
    }
    return types;
  }

  private static Optional<FieldName.TypeField> activeNumericFacetType(FieldDefinition field) {
    return SearchFieldDefinitionResolver.usesLegacyNumberFacet(field)
        ? field.numberFacetFieldDefinition().map(LuceneFacetContext::numericFacetType)
        : field.numberFieldDefinition().map(LuceneFacetContext::numericFacetType);
  }

  /** Resolves the validation obligations of a root facet from its eligible BSON spellings. */
  static Comparison rootFacetComparison(
      Collection<FieldDefinition> fields,
      boolean hasSearchComparison,
      boolean frozenRounded,
      boolean frozenDoubleOnly) {
    var types = EnumSet.noneOf(FieldName.TypeField.class);
    var searchRepresentations = EnumSet.noneOf(NumericFieldOptions.Representation.class);
    @Var boolean roundsModern = frozenRounded;
    for (var field : fields) {
      var explicit =
          field.numberFacetFieldDefinition().flatMap(NumberFacetFieldDefinition::facetComparison);
      if (explicit.isPresent()) {
        return explicit.get();
      }
      activeNumericFacetType(field).ifPresent(types::add);
      field
          .numberFieldDefinition()
          .ifPresent(n -> searchRepresentations.add(n.options().representation()));
      roundsModern |=
          SearchFieldDefinitionResolver.contributesRoundedModernDoubleFacet(
              field, Optional.empty());
    }
    if (frozenRounded) {
      types.add(FieldName.TypeField.NUMBER_DOUBLE_V2);
    }
    return inferComparison(
        types,
        searchRepresentations.size() > 1,
        hasSearchComparison,
        roundsModern,
        frozenDoubleOnly);
  }

  boolean roundsDoubleFacetOperands(
      FieldPath path, Optional<FieldPath> scope, FieldName.TypeField type) {
    return switch (type) {
      case NUMBER_DOUBLE_V2 ->
          this.fieldDefinitionResolver.roundsModernDoubleFacetOperands(path, scope);
      case NUMBER_DOUBLE_FACET ->
          getFacetField(
                  path,
                  scope,
                  field ->
                      SearchFieldDefinitionResolver.usesLegacyNumberFacet(field)
                          ? field
                              .numberFacetFieldDefinition()
                              .filter(legacy -> legacy.options().indexesIntegersAsDoubles())
                          : Optional.empty())
              .isPresent();
      default -> false;
    };
  }

  private static FieldName.TypeField numericFacetType(NumericFieldDefinition field) {
    boolean integer = field.options().representation() == NumericFieldOptions.Representation.INT64;
    return switch (field) {
      case NumberFacetFieldDefinition ignored ->
          integer
              ? FieldName.TypeField.NUMBER_INT64_FACET
              : FieldName.TypeField.NUMBER_DOUBLE_FACET;
      case NumberFieldDefinition ignored ->
          integer ? FieldName.TypeField.NUMBER_INT64_V2 : FieldName.TypeField.NUMBER_DOUBLE_V2;
    };
  }

  private static NumericFieldOptions.Representation numericRepresentation(
      FieldName.TypeField type) {
    return type == FieldName.TypeField.NUMBER_INT64_FACET
            || type == FieldName.TypeField.NUMBER_INT64_V2
        ? NumericFieldOptions.Representation.INT64
        : NumericFieldOptions.Representation.DOUBLE;
  }

  private boolean needsFacetAliasColumn(FieldPath path, FieldName.TypeField type) {
    return switch (type) {
      case DATE_FACET -> this.fieldDefinitionResolver.needsLegacyDateFacetAliasColumn(path);
      case NUMBER_INT64_FACET, NUMBER_DOUBLE_FACET ->
          this.fieldDefinitionResolver.needsLegacyNumberFacetAliasColumn(
              path, numericRepresentation(type));
      case NUMBER_INT64_V2, NUMBER_DOUBLE_V2 ->
          this.fieldDefinitionResolver.needsNumberFacetAliasColumn(
              path, numericRepresentation(type));
      default -> false;
    };
  }

  private NumericBucketOrdinals.Column boundaryColumn(
      FacetDefinition.BoundaryFacetDefinition<?> facet,
      FieldPath path,
      FieldName.TypeField type,
      boolean exact)
      throws InvalidQueryException {
    @Var var name = type.getLuceneFieldName(path, Optional.empty());
    if (needsFacetAliasColumn(path, type)) {
      validateFacetAliasColumn(path);
      name = FieldName.facetAliasColumn(name);
    }
    var edges = ImmutableLongArray.builder(facet.boundaries().size());
    if (facet instanceof FacetDefinition.DateFacetDefinition) {
      facet.boundaries().forEach(value -> edges.add(value.asDateTime().getValue()));
      return new NumericBucketOrdinals.Column(name, edges.build());
    }
    var numeric = (FacetDefinition.NumericFacetDefinition) facet;
    var representation = numericRepresentation(type);
    if (exact) {
      return NumericBucketOrdinals.Column.exactNumeric(name, type, numeric.boundaries());
    }
    boolean roundIntegerOperands = roundsDoubleFacetOperands(path, Optional.empty(), type);
    for (var value : numeric.boundaries()) {
      if (representation == NumericFieldOptions.Representation.INT64
          && value.isDouble()
          && value.doubleValue() >= 0x1.0p63) {
        // These trailing edges are beyond every int64 value, including Long.MAX_VALUE.
        break;
      }
      edges.add(getNumericRangeValue(value, type, roundIntegerOperands));
    }
    var encoded = edges.build();
    validateEncodedOrder(encoded, type);
    return new NumericBucketOrdinals.Column(name, encoded);
  }

  private static void validateEncodedOrder(ImmutableLongArray encoded, FieldName.TypeField type)
      throws InvalidQueryException {
    for (int i = 1; i < encoded.length(); i++) {
      if (encoded.get(i - 1) > encoded.get(i)) {
        throw new InvalidQueryException(
            "Facet boundaries are out of order for the " + type + " representation");
      }
    }
  }

  private void validateFacetAliasColumn(FieldPath path) throws InvalidQueryException {
    if (!this.fieldDefinitionResolver.hasFacetAliasColumns()) {
      throw new InvalidQueryException(
          "Rebuild the Search index to preserve facet values for every BSON spelling of '"
              + path
              + "'.");
    }
  }

  private Comparison facetComparison(
      FieldPath path, Optional<FieldPath> root, EnumSet<FieldName.TypeField> types) {
    boolean hasSearchComparison =
        this.fieldDefinitionResolver.usesExactNumericBoundaries(path, root);
    boolean frozenRounded = this.fieldDefinitionResolver.hasFrozenRoundedDoublePath(path, root);
    boolean frozenDoubleOnly =
        this.fieldDefinitionResolver.hasFrozenExactDoubleFacetPath(path, root);
    if (root.isEmpty() && path.isNested()) {
      var fields = this.fieldDefinitionResolver.getQueryFieldDefinitions(path, root);
      // An explicit facetComparison applies even when every active column is modern.
      if (types.stream().anyMatch(type -> !v2Types.contains(type))
          || declaresFacetComparison(fields)) {
        return rootFacetComparison(fields, hasSearchComparison, frozenRounded, frozenDoubleOnly);
      }
    }
    var validationTypes = EnumSet.copyOf(types);
    if (frozenRounded) {
      validationTypes.add(FieldName.TypeField.NUMBER_DOUBLE_V2);
    }
    return inferComparison(
        validationTypes,
        this.fieldDefinitionResolver.hasBothNumericRepresentations(path, root),
        hasSearchComparison,
        this.fieldDefinitionResolver.roundsModernDoubleFacetOperands(path, root),
        frozenDoubleOnly);
  }

  private static Comparison inferComparison(
      EnumSet<FieldName.TypeField> types,
      boolean mixedSearch,
      boolean hasSearchComparison,
      boolean roundsModern,
      boolean frozenDoubleOnly) {
    // A shadowed search column does not participate in a facet. An exported V2-only path
    // can still carry the explicit comparison rule of a formerly mixed source.
    if (types.stream().map(LuceneFacetContext::numericRepresentation).distinct().count() > 1
        || (types.stream().anyMatch(v2Types::contains)
            && (types.stream().allMatch(v2Types::contains) || !mixedSearch)
            && hasSearchComparison)) {
      return Comparison.BSON;
    }
    if (types.contains(FieldName.TypeField.NUMBER_DOUBLE_V2) || frozenDoubleOnly) {
      return roundsModern
          ? Comparison.MAPPED_WITH_DOUBLE_ROUNDING
          : Comparison.MAPPED_WITH_DOUBLE_CEILING;
    }
    return Comparison.MAPPED;
  }

  static LongRange[] ordinalRanges(FacetDefinition.BoundaryFacetDefinition<?> facet) {
    var ranges = new LongRange[facet.boundaries().size() - 1];
    for (int i = 0; i < ranges.length; i++) {
      ranges[i] = new LongRange(facet.boundaries().get(i).toString(), i, true, i, true);
    }
    return ranges;
  }

  LongRange[] getRanges(
      FacetDefinition.BoundaryFacetDefinition<? extends BsonValue> boundaryFacetDefinition,
      Optional<FieldPath> returnScope)
      throws InvalidQueryException {
    List<? extends BsonValue> boundaries = boundaryFacetDefinition.boundaries();
    FieldName.TypeField typeField = getBoundaryFacetFieldType(boundaryFacetDefinition, returnScope);
    checkState(boundaries.size() > 1, "facet boundaries must have at least 2 boundaries.");
    boolean roundIntegerOperands =
        roundsDoubleFacetOperands(
            FieldPath.parse(boundaryFacetDefinition.path()), returnScope, typeField);
    LongRange[] result = new LongRange[boundaries.size() - 1];
    for (int i = 1; i < boundaries.size(); i++) {
      result[i - 1] =
          new LongRange(
              boundaries.get(i - 1).toString(),
              getRangeValue(boundaries.get(i - 1), typeField, roundIntegerOperands),
              true,
              getRangeValue(boundaries.get(i), typeField, roundIntegerOperands),
              isOverflowingDouble(boundaries.get(i), typeField));
    }

    return result;
  }

  private long getRangeValue(
      BsonValue value, FieldName.TypeField type, boolean roundIntegerOperands) {
    return switch (value.getBsonType()) {
      case DATE_TIME -> value.asDateTime().getValue();
      case INT32, INT64, DOUBLE ->
          getNumericRangeValue(value.asNumber(), type, roundIntegerOperands);
      default -> {
        logger.error("Unexpected range boundary type: {}", value.getBsonType());
        yield Check.unreachable("Unexpected range boundary type");
      }
    };
  }

  private long getNumericRangeValue(
      BsonNumber number, FieldName.TypeField type, boolean roundIntegerOperands) {
    return switch (numericRepresentation(type)) {
      case DOUBLE -> BoundaryEncoder.encodeDoubleBoundary(number, type, roundIntegerOperands);
      case INT64 -> getInt64NumericRangeValue(number);
    };
  }

  private long getInt64NumericRangeValue(BsonNumber number) {
    return switch (number.getBsonType()) {
      case INT32 -> number.asInt32().longValue();
      case INT64 -> number.asInt64().getValue();
      case DOUBLE ->
          // This conversion does not overflow, but will cap large doubles
          // (see section on int64 representation in index.md for more details)
          (long) number.asDouble().getValue();
      default -> {
        logger.error("Unexpected BsonType for int64 numeric range: {}", number.getBsonType());
        yield Check.unreachable("Unexpected BsonType for int64 numeric range");
      }
    };
  }

  private boolean isOverflowingDouble(BsonValue value, FieldName.TypeField type) {
    return value.isDouble()
        && numericRepresentation(type) == NumericFieldOptions.Representation.INT64
        && value.asDouble().getValue() >= 0x1.0p63;
  }

  private <T> Optional<T> getFacetField(
      FieldPath path, Optional<FieldPath> scope, Function<FieldDefinition, Optional<T>> select) {
    return this.fieldDefinitionResolver.getQueryFieldDefinition(path, scope, select);
  }

  private void validateDefinition(FacetDefinition facetDefinition, Optional<FieldPath> embeddedPath)
      throws InvalidQueryException {
    FieldPath path = FieldPath.parse(facetDefinition.path());
    switch (facetDefinition) {
      case FacetDefinition.StringFacetDefinition stringFacetDefinition:
        if (getFacetField(path, embeddedPath, FieldDefinition::stringFacetFieldDefinition).isEmpty()
            && getFacetField(path, embeddedPath, FieldDefinition::tokenFieldDefinition).isEmpty()) {
          throwFieldNotIndexed(
              facetDefinition.path(), "token", embeddedPath.map(FieldPath::toString));
        }
        break;
      case FacetDefinition.NumericFacetDefinition numericFacetDefinition:
        if (embeddedPath.isPresent()
            && !this.searchIndexCapabilities.supportsEmbeddedNumericAndDateV2()) {
          throwEmbeddedNumberDateV2NotSupported();
        }

        if (getFacetField(path, embeddedPath, FieldDefinition::numberFacetFieldDefinition).isEmpty()
            && getFacetField(path, embeddedPath, FieldDefinition::numberFieldDefinition)
                .isEmpty()) {
          throwFieldNotIndexed(
              facetDefinition.path(), "number", embeddedPath.map(FieldPath::toString));
        }
        validateNumericBoundaries(numericFacetDefinition, embeddedPath);
        break;
      case FacetDefinition.DateFacetDefinition dateFacetDefinition:
        if (embeddedPath.isPresent()
            && !this.searchIndexCapabilities.supportsEmbeddedNumericAndDateV2()) {
          throwEmbeddedNumberDateV2NotSupported();
        }

        if (getFacetField(path, embeddedPath, FieldDefinition::dateFacetFieldDefinition).isEmpty()
            && getFacetField(path, embeddedPath, FieldDefinition::dateFieldDefinition).isEmpty()) {
          throwFieldNotIndexed(
              facetDefinition.path(), "date", embeddedPath.map(FieldPath::toString));
        }
        break;
    }
  }

  private void validateNumericBoundaries(
      FacetDefinition.NumericFacetDefinition facetDefinition, Optional<FieldPath> returnScope)
      throws InvalidQueryException {
    var path = FieldPath.parse(facetDefinition.path());
    var types =
        boundaryFacetTypes(
            facetDefinition.getType(),
            path,
            returnScope,
            getBoundaryFacetFieldType(facetDefinition, returnScope));
    var comparison = facetComparison(path, returnScope, types);
    boolean exact = comparison == Comparison.BSON;
    var error = facetDefinition.boundaryOrderError(exact);
    if (error.isPresent()) {
      throw new InvalidQueryException(error.get());
    }
    if (exact) {
      // Adjacent BSON edges can legitimately coincide in one of the storage representations.
      return;
    }
    for (var type : types) {
      validateDistinctBoundaries(
          facetDefinition, type, roundsDoubleFacetOperands(path, returnScope, type));
    }
    // A comparison rule can require the other double rule than the active modern column uses.
    boolean modernDouble = types.contains(FieldName.TypeField.NUMBER_DOUBLE_V2);
    boolean modernRounds =
        modernDouble
            && roundsDoubleFacetOperands(path, returnScope, FieldName.TypeField.NUMBER_DOUBLE_V2);
    if (comparison == Comparison.MAPPED_WITH_DOUBLE_ROUNDING && !modernRounds) {
      validateFrozenDoubleBoundaries(facetDefinition, true);
    }
    if ((comparison == Comparison.MAPPED_WITH_DOUBLE_CEILING && (!modernDouble || modernRounds))
        || this.fieldDefinitionResolver.hasFrozenExactDoubleFacetPath(path, returnScope)) {
      validateFrozenDoubleBoundaries(facetDefinition, false);
    }
  }

  private void validateFrozenDoubleBoundaries(
      FacetDefinition.NumericFacetDefinition facetDefinition, boolean round)
      throws InvalidQueryException {
    // Validate the source column's ordering as well as collisions. A modern column's NaN
    // sorts before finite values even when the remaining legacy column sorts it last.
    var type = FieldName.TypeField.NUMBER_DOUBLE_V2;
    validateDistinctBoundaries(facetDefinition, type, round);
    var edges = ImmutableLongArray.builder();
    facetDefinition
        .boundaries()
        .forEach(value -> edges.add(getNumericRangeValue(value, type, round)));
    validateEncodedOrder(edges.build(), type);
  }

  private void validateDistinctBoundaries(
      FacetDefinition.NumericFacetDefinition facetDefinition,
      FieldName.TypeField type,
      boolean roundIntegerOperands)
      throws InvalidQueryException {
    if (facetDefinition.boundaries().stream()
            .map(value -> getNumericRangeValue(value, type, roundIntegerOperands))
            .distinct()
            .count()
        < facetDefinition.boundaries().size()) {
      throw new InvalidQueryException(
          "Cannot use multiple consecutive boundaries that resolve to the same number.  This can "
              + "happen when resolving very large or very small numbers, depending on the chosen "
              + "representation for the field.");
    }
  }

  /**
   * Returns the field definition to use for number faceting.
   *
   * <p>If a `numberFacet` definition is present for this field, and no `number` definition is
   * present, this will return the `numberFacet` field definition.
   *
   * <p>If both `number` and `numberFacet` definitions are present, there are two options.
   *
   * <p>1) If both fields have the same options: This will return the `number` field definition, as
   * we will only store one lucene field under the `number` field name.
   *
   * <p>2) If the fields have different options: This will return the `numberFacet` field
   * definition.
   */
  private NumericFieldDefinition getNumberFacetFieldDefinition(
      FacetDefinition.NumericFacetDefinition facetDefinition, Optional<FieldPath> returnScope)
      throws InvalidQueryException {

    Optional<NumberFacetFieldDefinition> numberFacetFieldDef =
        returnScope.isPresent()
            ? Optional.empty()
            : getFacetField(
                FieldPath.parse(facetDefinition.path()),
                returnScope,
                FieldDefinition::numberFacetFieldDefinition);

    Optional<NumberFieldDefinition> numberFieldDef =
        getFacetField(
            FieldPath.parse(facetDefinition.path()),
            returnScope,
            FieldDefinition::numberFieldDefinition);

    if (returnScope.isPresent()) {
      if (numberFieldDef.isEmpty()) {
        throwPathNotIndexedWithNumberOrDateFieldEmbedded(
            facetDefinition, returnScope.get(), FieldTypeDefinition.Type.NUMBER);
      }
      validateIfvForEmbeddedNumericDateFacets();
      return numberFieldDef.get();
    }

    if (numberFacetFieldDef.isPresent()
        && (numberFieldDef.isEmpty()
            || !numberFieldDef.get().hasSameOptionsAs(numberFacetFieldDef.get()))) {
      return numberFacetFieldDef.get();
    }

    return numberFieldDef.orElseThrow(
        () -> new IllegalStateException("Numeric field is not indexed for faceting"));
  }

  /**
   * Returns the field definition to use for number faceting. If only one of `date` or `dateFacet`
   * is defined in the index, this will return whichever is present. If both `date` and `dateFacet`
   * definitions are present, this will return the `date` definition. Because `date` and `dateFacet`
   * have no options, if both are defined, we always only store a `date` field.
   */
  private DatetimeFieldDefinition dateFacetFieldDefinition(
      FacetDefinition.DateFacetDefinition facetDefinition, Optional<FieldPath> returnScope)
      throws InvalidQueryException {

    Optional<DateFacetFieldDefinition> dateFacetFieldDef =
        returnScope.isPresent()
            ? Optional.empty()
            : getFacetField(
                FieldPath.parse(facetDefinition.path()),
                Optional.empty(),
                FieldDefinition::dateFacetFieldDefinition);

    Optional<DateFieldDefinition> dateFieldDef =
        getFacetField(
            FieldPath.parse(facetDefinition.path()),
            returnScope,
            FieldDefinition::dateFieldDefinition);

    if (returnScope.isPresent()) {
      if (dateFieldDef.isEmpty()) {
        throwPathNotIndexedWithNumberOrDateFieldEmbedded(
            facetDefinition, returnScope.get(), FieldTypeDefinition.Type.DATE);
      }
      validateIfvForEmbeddedNumericDateFacets();
      return dateFieldDef.get();
    }

    if (dateFacetFieldDef.isPresent() && dateFieldDef.isEmpty()) {
      return dateFacetFieldDef.get();
    }

    return dateFieldDef.orElseThrow(
        () -> new IllegalStateException("Date field is not indexed for faceting"));
  }

  private void validateIfvForEmbeddedNumericDateFacets() throws InvalidQueryException {
    if (!this.searchIndexCapabilities.supportsEmbeddedNumericAndDateV2()) {
      throw new InvalidQueryException(
          "This index does not support faceting over dates in embeddedDocuments. "
              + "Upgrade your index in Atlas or perform a no-op index "
              + "definition update to use this feature.");
    }
  }

  private static void throwPathNotIndexedWithNumberOrDateFieldEmbedded(
      FacetDefinition facetDefinition, FieldPath returnScope, FieldTypeDefinition.Type type)
      throws InvalidQueryException {
    // numberFacet/dateFacet datatype not supported in embeddedDocuments, so number/date
    throw new InvalidQueryException(
        String.format(
            "Field '%s' at embeddedDocument path '%s' must be "
                + "indexed as type '%s' to perform %s faceting.",
            facetDefinition.path(),
            returnScope,
            type.toString().toLowerCase(),
            facetDefinition.getType().toString().toLowerCase()));
  }

  private static void throwEmbeddedNumberDateV2NotSupported() throws InvalidQueryException {
    throw new InvalidQueryException(
        "This index does not support faceting over numbers and dates in embeddedDocuments. "
            + "Upgrade or recreate your index to use this feature.");
  }

  private static void throwFieldNotIndexed(
      String path, String fieldType, Optional<String> embeddedPath) throws InvalidQueryException {
    if (embeddedPath.isPresent()) {
      throw new InvalidQueryException(
          String.format(
              "Cannot facet on field \"%s\" at embedded path \"%s\" because it was not indexed as a"
                  + " \"%s\" field under that path.",
              path, embeddedPath.get(), fieldType));
    }
    throw new InvalidQueryException(
        String.format(
            "Cannot facet on field \"%s\" because it was not indexed as a \"%s\" field of a"
                + " document type. If \"%s\" is indexed inside an embeddedDocuments field, add an"
                + " embeddedDocument block to the facet to scope to that path; otherwise index it"
                + " as a document-level \"%s\" field.",
            path, fieldType, path, fieldType));
  }
}
