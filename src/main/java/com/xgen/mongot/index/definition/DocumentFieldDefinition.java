package com.xgen.mongot.index.definition;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.parser.BsonDocumentBuilder;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.bson.parser.DocumentParser;
import com.xgen.mongot.util.bson.parser.Field;
import java.util.Collection;
import java.util.Collections;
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
    ImmutableSet<String> emptyIntegerJoinPaths)
    implements FieldTypeDefinition, HierarchicalFieldDefinition {

  public static class Fields {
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
            .asMap()
            .optional()
            .withDefault(Collections.emptyMap());
  }

  public DocumentFieldDefinition(
      DynamicDefinition dynamic,
      ImmutableMap<String, FieldDefinition> fields,
      FieldHierarchyContext fieldHierarchyContext) {
    this(dynamic, fields, fieldHierarchyContext, ImmutableSet.of());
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
      return create(
          parser.getField(Fields.DYNAMIC).unwrap(), parser.getField(Fields.FIELDS).unwrap());
    } catch (IllegalEmbeddedFieldException e) {
      return parser.getContext().handleSemanticError(e.getMessage());
    }
  }

  public static DocumentFieldDefinition fromMappingsBson(DocumentParser parser)
      throws BsonParseException {
    var mapping = fromBson(parser);
    validateNumericPolicies(mapping, Optional.empty(), Optional.empty(), new HashMap<>(), parser);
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
    return paths.isEmpty() ? mapping : mapping.withEmptyIntegerJoinPaths(paths);
  }

  private record NumericPath(Optional<FieldPath> root, FieldPath path) {}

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
      DocumentParser parser)
      throws BsonParseException {
    for (var entry : scope.fields().entrySet()) {
      var path =
          parent
              .map(p -> p.newChild(entry.getKey()))
              .orElseGet(() -> FieldPath.newRoot(entry.getKey()));
      var field = entry.getValue();
      var comparison = field.numberFieldDefinition().flatMap(NumberFieldDefinition::comparison);
      if (comparison.isPresent()) {
        var previous = policies.putIfAbsent(new NumericPath(root, path), comparison.get());
        if (previous != null && previous != comparison.get()) {
          parser
              .getContext()
              .handleSemanticError("Conflicting numericComparison rules for path '" + path + "'");
        }
      }
      if (field.documentFieldDefinition().isPresent()) {
        validateNumericPolicies(
            field.documentFieldDefinition().get(), Optional.of(path), root, policies, parser);
      }
      if (field.embeddedDocumentsFieldDefinition().isPresent()) {
        validateNumericPolicies(
            field.embeddedDocumentsFieldDefinition().get(),
            Optional.of(path),
            Optional.of(path),
            policies,
            parser);
      }
    }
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

  public DocumentFieldDefinition withEmptyIntegerJoinPaths(Collection<String> paths) {
    return new DocumentFieldDefinition(
        this.dynamic, this.fields, this.fieldHierarchyContext, ImmutableSet.copyOf(paths));
  }

  @Override
  public BsonDocument fieldTypeToBson() {
    return BsonDocumentBuilder.builder()
        .field(Fields.DYNAMIC, this.dynamic)
        .field(Fields.FIELDS, this.fields)
        .fieldOmitDefaultValue(
            Fields.EMPTY_INTEGER_JOIN_PATHS, this.emptyIntegerJoinPaths.stream().sorted().toList())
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
