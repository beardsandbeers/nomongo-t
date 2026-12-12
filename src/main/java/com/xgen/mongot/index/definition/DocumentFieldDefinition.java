package com.xgen.mongot.index.definition;

import com.google.common.collect.Comparators;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.parser.BsonDocumentBuilder;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.bson.parser.DocumentEncodable;
import com.xgen.mongot.util.bson.parser.DocumentParser;
import com.xgen.mongot.util.bson.parser.Field;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.bson.BsonDocument;

/**
 * DocumentFieldDefinition defines how mongot should index a field if its value in a document is an
 * object.
 */
public record DocumentFieldDefinition(
    DynamicDefinition dynamic,
    ImmutableMap<String, FieldDefinition> fields,
    FieldHierarchyContext fieldHierarchyContext,
    ImmutableSet<String> emptyIntegerJoinPaths,
    ImmutableSet<NumericPath> roundedDoublePaths,
    ImmutableSet<NumericPath> exactDoubleFacetPaths,
    ImmutableSet<NumericPath> emptyNumericPaths,
    ImmutableSet<NumericPath> multiColumnFacetPaths,
    ImmutableList<List<String>> returnScopeSourcePaths)
    implements FieldTypeDefinition, HierarchicalFieldDefinition {

  public static class Fields {
    public static final Field.WithDefault<List<List<String>>> RETURN_SCOPE_SOURCES =
        Field.builder("returnScopeSourcePaths")
            .stringField()
            .asList()
            .mustNotBeEmpty()
            .asList()
            .mustNotBeEmpty()
            .mustBeUnique()
            .optional()
            .withDefault(List.of());
    static final Field.WithDefault<List<NumericPath>> ROUNDED_DOUBLE_PATHS =
        numericPaths("roundedDoublePaths");
    static final Field.WithDefault<List<NumericPath>> EXACT_DOUBLE_FACET_PATHS =
        numericPaths("exactDoubleFacetPaths");
    static final Field.WithDefault<List<NumericPath>> EMPTY_NUMERIC_PATHS =
        numericPaths("emptyNumericPaths");
    static final Field.WithDefault<List<NumericPath>> MULTI_COLUMN_FACET_PATHS =
        numericPaths("multiColumnFacetPaths");

    private static Field.WithDefault<List<NumericPath>> numericPaths(String name) {
      return Field.builder(name)
          .classField(NumericPath::fromBson)
          .disallowUnknownFields()
          .asList()
          .mustBeUnique()
          .optional()
          .withDefault(List.of());
    }

    static final Field.WithDefault<List<String>> EMPTY_INTEGER_JOIN_PATHS =
        Field.builder("emptyIntegerJoinPaths")
            .stringField()
            .asList()
            .mustBeUnique()
            .optional()
            .withDefault(List.of());

    public static final Field.WithDefault<DynamicDefinition> DYNAMIC =
        Field.builder("dynamic")
            .classField(DynamicDefinition::fromBson)
            .optional()
            .withDefault(DynamicDefinition.DISABLED);

    static final Field.WithDefault<Map<String, FieldDefinition>> FIELDS =
        Field.builder("fields")
            .classField(FieldDefinition::fromBson)
            .asOrderedMap()
            .optional()
            .withDefault(Collections.emptyMap());
  }

  public DocumentFieldDefinition(
      DynamicDefinition dynamic,
      ImmutableMap<String, FieldDefinition> fields,
      FieldHierarchyContext fieldHierarchyContext) {
    this(dynamic, fields, fieldHierarchyContext, ImmutableSet.of(), ImmutableSet.of());
  }

  public DocumentFieldDefinition(
      DynamicDefinition dynamic,
      ImmutableMap<String, FieldDefinition> fields,
      FieldHierarchyContext fieldHierarchyContext,
      ImmutableSet<String> emptyIntegerJoinPaths) {
    this(dynamic, fields, fieldHierarchyContext, emptyIntegerJoinPaths, ImmutableSet.of());
  }

  public DocumentFieldDefinition(
      DynamicDefinition dynamic,
      ImmutableMap<String, FieldDefinition> fields,
      FieldHierarchyContext fieldHierarchyContext,
      ImmutableSet<String> emptyIntegerJoinPaths,
      ImmutableSet<NumericPath> roundedDoublePaths) {
    this(
        dynamic,
        fields,
        fieldHierarchyContext,
        emptyIntegerJoinPaths,
        roundedDoublePaths,
        ImmutableSet.of());
  }

  public DocumentFieldDefinition(
      DynamicDefinition dynamic,
      ImmutableMap<String, FieldDefinition> fields,
      FieldHierarchyContext fieldHierarchyContext,
      ImmutableSet<String> emptyIntegerJoinPaths,
      ImmutableSet<NumericPath> roundedDoublePaths,
      ImmutableSet<NumericPath> exactDoubleFacetPaths) {
    this(
        dynamic,
        fields,
        fieldHierarchyContext,
        emptyIntegerJoinPaths,
        roundedDoublePaths,
        exactDoubleFacetPaths,
        ImmutableSet.of(),
        ImmutableSet.of(),
        ImmutableList.of());
  }

  public DocumentFieldDefinition(
      DynamicDefinition dynamic,
      Map<String, FieldDefinition> fields,
      FieldHierarchyContext fieldHierarchyContext) {
    this(dynamic, ImmutableMap.copyOf(fields), fieldHierarchyContext, ImmutableSet.of());
  }

  /**
   * Method for instantiating a {@link DocumentFieldDefinition} from dynamic and fields. Assumes
   * {@code fields} has no two {@link EmbeddedDocumentsFieldDefinition} fields defined for any given
   * path.
   *
   * <p>Throws a {@link IllegalEmbeddedFieldException} if {@code fields} are not legally specified
   * as described here.
   */
  public static DocumentFieldDefinition create(
      DynamicDefinition dynamic, Map<String, FieldDefinition> fields)
      throws IllegalEmbeddedFieldException {
    return new DocumentFieldDefinition(
        dynamic, fields, FieldHierarchyContext.createForDocumentsField(fields));
  }

  public static DocumentFieldDefinition fromBson(DocumentParser parser) throws BsonParseException {
    try {
      var dynamic = parser.getField(Fields.DYNAMIC).unwrap();
      var parsed =
          FieldHierarchyContext.parseFields(parser.getField(Fields.FIELDS).unwrap(), false);
      return new DocumentFieldDefinition(dynamic, parsed.fields(), parsed.hierarchy());
    } catch (IllegalEmbeddedFieldException e) {
      return parser.getContext().handleSemanticError(e.getMessage());
    }
  }

  public static DocumentFieldDefinition fromMappingsBson(DocumentParser parser)
      throws BsonParseException {
    var mapping = fromBson(parser);
    var rounded = parser.getField(Fields.ROUNDED_DOUBLE_PATHS).unwrap();
    var exactFacet = parser.getField(Fields.EXACT_DOUBLE_FACET_PATHS).unwrap();
    var emptyNumbers = ImmutableSet.copyOf(parser.getField(Fields.EMPTY_NUMERIC_PATHS).unwrap());
    var multiColumn =
        ImmutableSet.copyOf(parser.getField(Fields.MULTI_COLUMN_FACET_PATHS).unwrap());
    var unresolved = new HashSet<>(rounded);
    if (!Collections.disjoint(unresolved, exactFacet)) {
      return parser
          .getContext()
          .handleSemanticError(
              "roundedDoublePaths and exactDoubleFacetPaths conflict for the same path and scope");
    }
    unresolved.addAll(exactFacet);
    var retainedFacets = new HashSet<NumericPath>();
    var facetComparisons = new HashMap<String, NumberFacetFieldDefinition.Comparison>();
    validateNumericPolicies(
        mapping,
        Optional.empty(),
        Optional.empty(),
        new HashMap<>(),
        facetComparisons,
        unresolved,
        emptyNumbers,
        retainedFacets,
        parser);
    if (!facetComparisons.isEmpty() && SearchIndexDefinition.hasDynamicMappings(mapping)) {
      return parser.getContext().handleSemanticError("facetComparison requires static mappings");
    }
    if (!emptyNumbers.isEmpty()
        && (!retainedFacets.containsAll(emptyNumbers)
            || SearchIndexDefinition.hasDynamicMappings(mapping))) {
      return parser
          .getContext()
          .handleSemanticError(
              "emptyNumericPaths requires a surviving root numberFacet and no modern number for the"
                  + " path in static mappings");
    }
    if (!unresolved.isEmpty()
        || ((!rounded.isEmpty() || !exactFacet.isEmpty())
            && SearchIndexDefinition.hasDynamicMappings(mapping))) {
      String policy = exactFacet.isEmpty() ? "roundedDoublePaths" : "Numeric replay metadata";
      return parser
          .getContext()
          .handleSemanticError(
              policy
                  + " requires explicitly mapped double representations in the named scopes of a"
                  + " static mapping");
    }
    if (!multiColumn.isEmpty()) {
      var numericPaths = new HashSet<String>();
      collectRootNumericPaths(mapping, Optional.empty(), numericPaths);
      if (SearchIndexDefinition.hasDynamicMappings(mapping)
          || !multiColumn.stream()
              .allMatch(
                  path ->
                      path.embeddedRoot().isEmpty()
                          && path.path().contains(".")
                          && numericPaths.contains(path.path()))) {
        return parser
            .getContext()
            .handleSemanticError(
                "multiColumnFacetPaths requires a dotted root number or numberFacet in static"
                    + " mappings");
      }
    }
    var paths = parser.getField(Fields.EMPTY_INTEGER_JOIN_PATHS).unwrap();
    if (!paths.isEmpty()) {
      var expected = new HashSet<>(paths);
      var reachable = new HashSet<String>();
      if (!validateFrozenJoinPaths(mapping, Optional.empty(), expected, reachable)
          || !reachable.containsAll(expected)) {
        return parser
            .getContext()
            .handleSemanticError(
                "emptyIntegerJoinPaths requires explicitly mapped paths in static mappings");
      }
    }
    var scopes = parser.getField(Fields.RETURN_SCOPE_SOURCES).unwrap();
    var result =
        paths.isEmpty()
                && rounded.isEmpty()
                && exactFacet.isEmpty()
                && emptyNumbers.isEmpty()
                && multiColumn.isEmpty()
            ? mapping
            : new DocumentFieldDefinition(
                mapping.dynamic,
                mapping.fields,
                mapping.fieldHierarchyContext,
                ImmutableSet.copyOf(paths),
                ImmutableSet.copyOf(rounded),
                ImmutableSet.copyOf(exactFacet),
                emptyNumbers,
                multiColumn,
                ImmutableList.of());
    try {
      return result.withReturnScopeSourcePaths(scopes);
    } catch (IllegalArgumentException invalid) {
      return parser.getContext().handleSemanticError(invalid.getMessage());
    }
  }

  private static void collectRootNumericPaths(
      DocumentFieldDefinition scope, Optional<FieldPath> parent, Set<String> paths) {
    for (var entry : scope.fields().entrySet()) {
      var path =
          parent
              .map(p -> p.newChild(entry.getKey()))
              .orElseGet(() -> FieldPath.newRoot(entry.getKey()));
      var field = entry.getValue();
      if (field.numberFieldDefinition().isPresent()
          || field.numberFacetFieldDefinition().isPresent()) {
        paths.add(path.toString());
      }
      if (field.documentFieldDefinition().isPresent()) {
        collectRootNumericPaths(field.documentFieldDefinition().get(), Optional.of(path), paths);
      }
    }
  }

  /** A public numeric path and its optional embedded-document query scope. */
  public record NumericPath(String path, Optional<String> embeddedRoot)
      implements DocumentEncodable, Comparable<NumericPath> {
    private static final Comparator<NumericPath> ORDER =
        Comparator.comparing(NumericPath::path)
            .thenComparing(
                NumericPath::embeddedRoot, Comparators.emptiesFirst(Comparator.naturalOrder()));
    private static final Field.Required<String> PATH =
        Field.builder("path").stringField().required();
    private static final Field.Optional<String> EMBEDDED_ROOT =
        Field.builder("embeddedRoot").stringField().optional().noDefault();

    static NumericPath fromBson(DocumentParser parser) throws BsonParseException {
      return new NumericPath(
          parser.getField(PATH).unwrap(), parser.getField(EMBEDDED_ROOT).unwrap());
    }

    @Override
    public BsonDocument toBson() {
      return BsonDocumentBuilder.builder()
          .field(PATH, this.path)
          .field(EMBEDDED_ROOT, this.embeddedRoot)
          .build();
    }

    @Override
    public int compareTo(NumericPath other) {
      return ORDER.compare(this, other);
    }
  }

  private record ExplicitVector(FieldPath spelling, VectorFieldSpecification specification) {}

  /** Validate new user definitions without preventing older internal definitions from reopening. */
  public void validateExplicitVectorAliases(DocumentParser parser) throws BsonParseException {
    validateExplicitVectorAliases(this, Optional.empty(), new HashMap<>(), parser);
  }

  private static void validateExplicitVectorAliases(
      DocumentFieldDefinition scope,
      Optional<FieldPath> parent,
      Map<String, ExplicitVector> vectors,
      DocumentParser parser)
      throws BsonParseException {
    for (var entry : scope.fields().entrySet()) {
      var path =
          parent
              .map(p -> p.newChild(entry.getKey()))
              .orElseGet(() -> FieldPath.newRoot(entry.getKey()));
      var field = entry.getValue();
      var vector =
          field
              .searchIndexVectorFieldDefinition()
              .map(SearchIndexVectorFieldDefinition::specification)
              .or(
                  () ->
                      field
                          .knnVectorFieldDefinition()
                          .map(KnnVectorFieldDefinition::specification));
      if (vector.isPresent()) {
        var spec = vector.get();
        var previous = vectors.putIfAbsent(path.toString(), new ExplicitVector(path, spec));
        if (previous != null && !previous.specification().equals(spec)) {
          parser
              .getContext()
              .handleSemanticError(
                  "Conflicting vector specifications for path '%s': %s uses %s, %s uses %s"
                      .formatted(
                          path,
                          previous.spelling().getSegments(),
                          previous.specification().toBson(),
                          path.getSegments(),
                          spec.toBson()));
        }
      }
      if (field.documentFieldDefinition().isPresent()) {
        validateExplicitVectorAliases(
            field.documentFieldDefinition().get(), Optional.of(path), vectors, parser);
      }
    }
  }

  private static void validateNumericPolicies(
      HierarchicalFieldDefinition scope,
      Optional<FieldPath> parent,
      Optional<FieldPath> root,
      Map<NumericPath, NumberFieldDefinition.Comparison> policies,
      Map<String, NumberFacetFieldDefinition.Comparison> facetComparisons,
      Set<NumericPath> unresolved,
      Set<NumericPath> emptyNumbers,
      Set<NumericPath> retainedFacets,
      DocumentParser parser)
      throws BsonParseException {
    for (var entry : scope.fields().entrySet()) {
      var path =
          parent
              .map(p -> p.newChild(entry.getKey()))
              .orElseGet(() -> FieldPath.newRoot(entry.getKey()));
      var field = entry.getValue();
      var comparison = field.numberFieldDefinition().flatMap(NumberFieldDefinition::comparison);
      var facet =
          field.numberFacetFieldDefinition().flatMap(NumberFacetFieldDefinition::facetComparison);
      if (facet.isPresent()) {
        if (root.isPresent() || !path.toString().contains(".")) {
          parser.getContext().handleSemanticError("facetComparison requires a dotted root facet");
        }
        var previous = facetComparisons.putIfAbsent(path.toString(), facet.get());
        if (previous != null && previous != facet.get()) {
          parser
              .getContext()
              .handleSemanticError("Conflicting facetComparison rules for path '" + path + "'");
        }
      }
      if (!emptyNumbers.isEmpty() && root.isEmpty()) {
        var key = new NumericPath(path.toString(), Optional.empty());
        if (emptyNumbers.contains(key)) {
          if (field.numberFieldDefinition().isPresent()) {
            parser
                .getContext()
                .handleSemanticError(
                    "emptyNumericPaths cannot refer to a field with a modern number mapping: "
                        + key.path());
          }
          if (key.path().contains(".") && field.numberFacetFieldDefinition().isPresent()) {
            retainedFacets.add(key);
          }
        }
      }
      if (!unresolved.isEmpty()
          && (field
                  .numberFieldDefinition()
                  .filter(DocumentFieldDefinition::usesDoubleColumn)
                  .isPresent()
              || field
                  .numberFacetFieldDefinition()
                  .filter(DocumentFieldDefinition::usesDoubleColumn)
                  .isPresent())) {
        unresolved.remove(new NumericPath(path.toString(), root.map(FieldPath::toString)));
      }
      if (comparison.isPresent()) {
        var previous =
            policies.putIfAbsent(
                new NumericPath(path.toString(), root.map(FieldPath::toString)), comparison.get());
        if (previous != null && previous != comparison.get()) {
          parser
              .getContext()
              .handleSemanticError("Conflicting numericComparison rules for path '" + path + "'");
        }
      }
      if (field.documentFieldDefinition().isPresent()) {
        validateNumericPolicies(
            field.documentFieldDefinition().get(),
            Optional.of(path),
            root,
            policies,
            facetComparisons,
            unresolved,
            emptyNumbers,
            retainedFacets,
            parser);
      }
      if (field.embeddedDocumentsFieldDefinition().isPresent()) {
        validateNumericPolicies(
            field.embeddedDocumentsFieldDefinition().get(),
            Optional.of(path),
            Optional.of(path),
            policies,
            facetComparisons,
            unresolved,
            emptyNumbers,
            retainedFacets,
            parser);
      }
    }
  }

  private static boolean usesDoubleColumn(NumericFieldDefinition field) {
    return field.options().representation() == NumericFieldOptions.Representation.DOUBLE;
  }

  private static boolean validateFrozenJoinPaths(
      DocumentFieldDefinition scope,
      Optional<FieldPath> parent,
      Set<String> expected,
      Set<String> reachable) {
    if (scope.dynamic().isEnabled()) {
      return false;
    }
    for (var entry : scope.fields().entrySet()) {
      var path =
          parent
              .map(p -> p.newChild(entry.getKey()))
              .orElseGet(() -> FieldPath.newRoot(entry.getKey()));
      var field = entry.getValue();
      if (expected.contains(path.toString())) {
        if (field
            .numberFieldDefinition()
            .filter(NumberFieldDefinition::indexesIntegerJoinKeys)
            .isPresent()) {
          return false;
        }
        reachable.add(path.toString());
      }
      if (field.documentFieldDefinition().isPresent()
          && !validateFrozenJoinPaths(
              field.documentFieldDefinition().get(), Optional.of(path), expected, reachable)) {
        return false;
      }
    }
    return true;
  }

  /** Resolve colliding embedded declarations by structural BSON keys, independently of map size. */
  public DocumentFieldDefinition withReturnScopeSourcePaths(List<List<String>> paths) {
    if (paths.isEmpty()) {
      return this;
    }
    if (SearchIndexDefinition.hasDynamicMappings(this)) {
      throw new IllegalArgumentException("returnScopeSourcePaths requires static mappings");
    }
    var declarations = SearchIndexDefinition.collectEmbeddedScopes(this);
    var selected = new HashMap<FieldPath, EmbeddedDocumentsFieldDefinition>();
    for (var keys : paths) {
      String path = String.join(".", keys);
      var choices = declarations.get(path);
      var declaration = choices.stream().filter(scope -> scope.keys().equals(keys)).findFirst();
      if (choices.size() < 2
          || declaration.isEmpty()
          || selected.put(FieldPath.parse(path), declaration.get().mapping()) != null) {
        throw new IllegalArgumentException(
            "returnScopeSourcePaths must select one existing declaration per aliased embedded"
                + " root");
      }
    }
    return new DocumentFieldDefinition(
        this.dynamic,
        this.fields,
        this.fieldHierarchyContext.withReturnScopes(selected),
        this.emptyIntegerJoinPaths,
        this.roundedDoublePaths,
        this.exactDoubleFacetPaths,
        this.emptyNumericPaths,
        this.multiColumnFacetPaths,
        ImmutableList.copyOf(paths.stream().map(List::copyOf).toList()));
  }

  public DocumentFieldDefinition withEmptyIntegerJoinPaths(Collection<String> paths) {
    return new DocumentFieldDefinition(
        this.dynamic,
        this.fields,
        this.fieldHierarchyContext,
        ImmutableSet.copyOf(paths),
        this.roundedDoublePaths,
        this.exactDoubleFacetPaths,
        this.emptyNumericPaths,
        this.multiColumnFacetPaths,
        this.returnScopeSourcePaths);
  }

  public DocumentFieldDefinition withRoundedDoublePaths(Collection<NumericPath> paths) {
    return new DocumentFieldDefinition(
        this.dynamic,
        this.fields,
        this.fieldHierarchyContext,
        this.emptyIntegerJoinPaths,
        ImmutableSet.copyOf(paths),
        this.exactDoubleFacetPaths,
        this.emptyNumericPaths,
        this.multiColumnFacetPaths,
        this.returnScopeSourcePaths);
  }

  public DocumentFieldDefinition withExactDoubleFacetPaths(Collection<NumericPath> paths) {
    return new DocumentFieldDefinition(
        this.dynamic,
        this.fields,
        this.fieldHierarchyContext,
        this.emptyIntegerJoinPaths,
        this.roundedDoublePaths,
        ImmutableSet.copyOf(paths),
        this.emptyNumericPaths,
        this.multiColumnFacetPaths,
        this.returnScopeSourcePaths);
  }

  public DocumentFieldDefinition withEmptyNumericPaths(Collection<NumericPath> paths) {
    return new DocumentFieldDefinition(
        this.dynamic,
        this.fields,
        this.fieldHierarchyContext,
        this.emptyIntegerJoinPaths,
        this.roundedDoublePaths,
        this.exactDoubleFacetPaths,
        ImmutableSet.copyOf(paths),
        this.multiColumnFacetPaths,
        this.returnScopeSourcePaths);
  }

  public DocumentFieldDefinition withMultiColumnFacetPaths(Collection<NumericPath> paths) {
    return new DocumentFieldDefinition(
        this.dynamic,
        this.fields,
        this.fieldHierarchyContext,
        this.emptyIntegerJoinPaths,
        this.roundedDoublePaths,
        this.exactDoubleFacetPaths,
        this.emptyNumericPaths,
        ImmutableSet.copyOf(paths),
        this.returnScopeSourcePaths);
  }

  @Override
  public BsonDocument fieldTypeToBson() {
    return BsonDocumentBuilder.builder()
        .field(Fields.DYNAMIC, this.dynamic)
        .field(Fields.FIELDS, fieldsForBson())
        .fieldOmitDefaultValue(Fields.RETURN_SCOPE_SOURCES, this.returnScopeSourcePaths)
        .fieldOmitDefaultValue(
            Fields.EMPTY_INTEGER_JOIN_PATHS, this.emptyIntegerJoinPaths.stream().sorted().toList())
        .fieldOmitDefaultValue(
            Fields.ROUNDED_DOUBLE_PATHS, this.roundedDoublePaths.stream().sorted().toList())
        .fieldOmitDefaultValue(
            Fields.EXACT_DOUBLE_FACET_PATHS, this.exactDoubleFacetPaths.stream().sorted().toList())
        .fieldOmitDefaultValue(
            Fields.EMPTY_NUMERIC_PATHS, this.emptyNumericPaths.stream().sorted().toList())
        .fieldOmitDefaultValue(
            Fields.MULTI_COLUMN_FACET_PATHS, this.multiColumnFacetPaths.stream().sorted().toList())
        .build();
  }

  @Override
  public Type getType() {
    return Type.DOCUMENT;
  }

  /**
   * Returns the FieldDefinition for the field if it exists, or empty if the field is not in the
   * definition.
   */
  @Override
  public Optional<FieldDefinition> getField(String fieldName) {
    return Optional.ofNullable(this.fields.get(fieldName));
  }

  /**
   * True if this document declares an auto-embed field anywhere in its {@code document} subtree.
   * {@code embeddedDocuments} subtrees are not searched: auto-embed fields inside them are rejected
   * at validation.
   */
  public boolean containsSearchAutoEmbedField() {
    return this.fields.values().stream()
        .anyMatch(
            fieldDef ->
                fieldDef.searchAutoEmbedFieldDefinition().isPresent()
                    || fieldDef
                        .documentFieldDefinition()
                        .map(DocumentFieldDefinition::containsSearchAutoEmbedField)
                        .orElse(false));
  }
}
