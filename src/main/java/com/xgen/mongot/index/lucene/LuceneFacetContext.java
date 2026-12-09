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
import com.xgen.mongot.index.definition.NumberFieldDefinition;
import com.xgen.mongot.index.definition.NumericFieldDefinition;
import com.xgen.mongot.index.definition.NumericFieldOptions;
import com.xgen.mongot.index.definition.SearchFieldDefinitionResolver;
import com.xgen.mongot.index.definition.SearchIndexCapabilities;
import com.xgen.mongot.index.definition.StringFacetFieldDefinition;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.util.LuceneDoubleConversionUtils;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.ReturnScope;
import com.xgen.mongot.index.query.aggregation.NumericBucketOrdinals;
import com.xgen.mongot.index.query.collectors.AggregationFacetDefinition;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.index.query.collectors.FacetDefinition;
import com.xgen.mongot.index.query.operators.EmbeddedDocumentScope;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.CheckedStream;
import com.xgen.mongot.util.FieldPath;
import java.util.ArrayList;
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
      FieldName.TypeField aggregationType) {
    try {
      var primary = getBoundaryFacetFieldType(facet, scope);
      var columns = boundaryBucketOrdinals(facet, scope, primary);
      if (columns.isPresent() || primary == aggregationType) {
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
              + "\" because it uses a legacy stringFacet mapping. Search aggregation requires a"
              + " token field.");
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
    var types = boundaryFacetTypes(facet, path, root, primary);
    boolean useAliasColumn =
        root.isEmpty()
            && path.isNested()
            && types.stream().anyMatch(type -> needsFacetAliasColumn(path, type));
    if (!useAliasColumn && (types.size() < 2 || types.stream().allMatch(v2Types::contains))) {
      return numericBucketOrdinals(facet, root, primary);
    }
    boolean exact =
        facet instanceof FacetDefinition.NumericFacetDefinition
            && usesExactFacetBoundaries(path, root, types);
    var columns = new ArrayList<NumericBucketOrdinals.Column>();
    for (var type : types) {
      columns.add(boundaryColumn(facet, path, type, exact));
    }
    return Optional.of(new NumericBucketOrdinals(columns));
  }

  private EnumSet<FieldName.TypeField> boundaryFacetTypes(
      FacetDefinition.BoundaryFacetDefinition<?> facet,
      FieldPath path,
      Optional<FieldPath> root,
      FieldName.TypeField primary) {
    if (root.isPresent() || !path.isNested()) {
      return EnumSet.of(primary);
    }
    // Each spelling contributes using the same precedence as a single-spelling mapping.
    var types = EnumSet.noneOf(FieldName.TypeField.class);
    for (var field : this.fieldDefinitionResolver.getQueryFieldDefinitions(path, root)) {
      if (facet instanceof FacetDefinition.DateFacetDefinition) {
        if (field.dateFieldDefinition().isPresent()) {
          types.add(FieldName.TypeField.DATE_V2);
        } else if (field.dateFacetFieldDefinition().isPresent()) {
          types.add(FieldName.TypeField.DATE_FACET);
        }
      } else {
        var modern = field.numberFieldDefinition();
        var legacy = field.numberFacetFieldDefinition();
        if (SearchFieldDefinitionResolver.usesLegacyNumberFacet(field)) {
          types.add(numericFacetType(legacy.orElseThrow()));
        } else {
          modern.map(LuceneFacetContext::numericFacetType).ifPresent(types::add);
        }
      }
    }

    return types.isEmpty() ? EnumSet.of(primary) : types;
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
    for (var value : numeric.boundaries()) {
      if (representation == NumericFieldOptions.Representation.INT64
          && value.isDouble()
          && value.doubleValue() >= 0x1.0p63) {
        // These trailing edges are beyond every int64 value, including Long.MAX_VALUE.
        break;
      }
      edges.add(getNumericRangeValue(value, representation, type));
    }
    var encoded = edges.build();
    for (int i = 1; i < encoded.length(); i++) {
      if (encoded.get(i - 1) > encoded.get(i)) {
        throw new InvalidQueryException(
            "Facet boundaries are out of order for the " + type + " representation");
      }
    }
    return new NumericBucketOrdinals.Column(name, encoded);
  }

  private void validateFacetAliasColumn(FieldPath path) throws InvalidQueryException {
    if (!this.fieldDefinitionResolver.hasFacetAliasColumns()) {
      throw new InvalidQueryException(
          "Rebuild the Search index to preserve facet values for every BSON spelling of '"
              + path
              + "'.");
    }
  }

  private boolean usesExactFacetBoundaries(
      FieldPath path, Optional<FieldPath> root, EnumSet<FieldName.TypeField> types) {
    if (types.stream().map(LuceneFacetContext::numericRepresentation).distinct().count() > 1) {
      return true;
    }
    if (types.stream().noneMatch(v2Types::contains)) {
      return false;
    }
    // A legacy facet can shadow one of two V2 search representations. Only the columns
    // selected for faceting count here. A replay with a single V2 representation can
    // still carry the comparison policy of its original mixed mapping.
    return (types.stream().allMatch(v2Types::contains)
            || !this.fieldDefinitionResolver.hasBothNumericRepresentations(path, root))
        && this.fieldDefinitionResolver.usesExactNumericBoundaries(path, root);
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
    LongRange[] result = new LongRange[boundaries.size() - 1];
    for (int i = 1; i < boundaries.size(); i++) {
      result[i - 1] =
          new LongRange(
              boundaries.get(i - 1).toString(),
              getRangeValue(boundaries.get(i - 1), boundaryFacetDefinition, typeField, returnScope),
              true,
              getRangeValue(boundaries.get(i), boundaryFacetDefinition, typeField, returnScope),
              isOverflowingDouble(boundaries.get(i), boundaryFacetDefinition, returnScope));
    }

    return result;
  }

  private long getRangeValue(
      BsonValue value,
      FacetDefinition facetDefinition,
      FieldName.TypeField typeField,
      Optional<FieldPath> returnScope)
      throws InvalidQueryException {
    return switch (value.getBsonType()) {
      case DATE_TIME -> value.asDateTime().getValue();
      case INT32, INT64, DOUBLE ->
          getNumericRangeValue(
              value.asNumber(),
              getNumberFacetFieldDefinition(
                      (FacetDefinition.NumericFacetDefinition) facetDefinition, returnScope)
                  .options()
                  .representation(),
              typeField);
      default -> {
        logger.error("Unexpected facet type for range value: {}", facetDefinition.getType());
        yield Check.unreachable("Unexpected facet type for range value");
      }
    };
  }

  /** Returns the numeric range value based on representation */
  private long getNumericRangeValue(
      BsonNumber number,
      NumericFieldOptions.Representation representation,
      FieldName.TypeField typeField) {
    return switch (representation) {
      case DOUBLE -> getDoubleNumericRangeValue(number, typeField);
      case INT64 -> getInt64NumericRangeValue(number);
    };
  }

  /** Returns numeric range value for a given number depending on the typeField */
  private long getDoubleNumericRangeValue(BsonNumber number, FieldName.TypeField typeField) {
    return switch (number.getBsonType()) {
      case INT32, INT64 ->
          v2Types.contains(typeField)
              ? LuceneDoubleConversionUtils.toMqlSortableLong(
                  LuceneDoubleConversionUtils.ceilingDouble(number.longValue()))
              : LuceneDoubleConversionUtils.toLong(
                  LuceneDoubleConversionUtils.ceilingDouble(number.longValue()));
      case DOUBLE ->
          v2Types.contains(typeField)
              ? LuceneDoubleConversionUtils.toMqlSortableLong(number.asDouble().getValue())
              : LuceneDoubleConversionUtils.toLong(number.asDouble().getValue());
      default -> {
        logger.error("Unexpected BsonType for double numeric range: {}", number.getBsonType());
        yield Check.unreachable("Unexpected BsonType for double numeric range");
      }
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

  private boolean isOverflowingDouble(
      BsonValue value,
      FacetDefinition.BoundaryFacetDefinition<? extends BsonValue> facetDefinition,
      Optional<FieldPath> returnScope)
      throws InvalidQueryException {
    return facetDefinition.getType() == FacetDefinition.Type.NUMBER
        && getNumberFacetFieldDefinition(
                    (FacetDefinition.NumericFacetDefinition) facetDefinition, returnScope)
                .options()
                .representation()
            == NumericFieldOptions.Representation.INT64
        && value.isDouble()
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
            facetDefinition,
            path,
            returnScope,
            getBoundaryFacetFieldType(facetDefinition, returnScope));
    boolean exact = usesExactFacetBoundaries(path, returnScope, types);
    var error = facetDefinition.boundaryOrderError(exact);
    if (error.isPresent()) {
      throw new InvalidQueryException(error.get());
    }
    if (exact) {
      // Adjacent BSON edges can legitimately coincide in one of the storage representations.
      return;
    }
    for (var type : types) {
      var representation = numericRepresentation(type);
      if (facetDefinition.boundaries().stream()
              .map(value -> getNumericRangeValue(value, representation, type))
              .distinct()
              .count()
          < facetDefinition.boundaries().size()) {
        throw new InvalidQueryException(
            "Cannot use multiple consecutive boundaries that resolve to the same number.  This can "
                + "happen when resolving very large or very small numbers, depending on the chosen "
                + "representation for the field.");
      }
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
