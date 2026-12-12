package com.xgen.mongot.index.definition;

import com.google.common.collect.ImmutableSet;
import com.xgen.mongot.featureflag.Feature;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.lucene.field.FieldName.TypeField;
import com.xgen.mongot.index.query.sort.MetaSortOptions;
import com.xgen.mongot.index.query.sort.MongotSortField;
import com.xgen.mongot.index.query.sort.Sort;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.index.version.IndexCapabilities;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.bson.parser.DocumentParser;
import com.xgen.mongot.util.bson.parser.Field;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.collections4.Trie;
import org.apache.commons.collections4.trie.PatriciaTrie;

public class IndexSortValidator {
  public static final Field.WithDefault<Map<String, List<List<String>>>> SOURCE_PATHS =
      Field.builder("indexSortSourcePaths")
          .stringField()
          .asList()
          .mustNotBeEmpty()
          .asList()
          .mustNotBeEmpty()
          .mustBeUnique()
          .asMap()
          .mustNotBeEmpty()
          .optional()
          .withDefault(Map.of());

  /** These paths restrict the physical sort only. Logical reads still merge all declarations. */
  public static Optional<Sort> parseSort(
      DocumentParser parser, Field.Optional<Sort> field, DocumentFieldDefinition mapping)
      throws BsonParseException {
    var sort = parser.getField(field).unwrap();
    var sources = parser.getField(SOURCE_PATHS).unwrap();
    if (sources.isEmpty()) {
      return sort;
    }
    if (sort.isEmpty() || SearchIndexDefinition.hasDynamicMappings(mapping)) {
      return parser
          .getContext()
          .handleSemanticError("indexSortSourcePaths requires a sort and static mappings");
    }
    var selected = new Sort(sort.get().fields(), sources);
    resolveSources(selected, mapping);
    return Optional.of(selected);
  }

  static Map<String, FieldDefinition> resolveSources(Sort sort, DocumentFieldDefinition mapping)
      throws BsonParseException {
    if (sort.indexSortSourcePaths().isEmpty()) {
      return Map.of();
    }
    var selected = new LinkedHashMap<String, FieldDefinition>();
    for (var entry : sort.indexSortSourcePaths().entrySet()) {
      String key = entry.getKey();
      if (sort.fields().stream().noneMatch(f -> f.field().toString().equals(key))) {
        throw new BsonParseException(
            "indexSortSourcePaths refers to an unknown sort key: " + key, Optional.empty());
      }
      for (var segments : entry.getValue()) {
        FieldDefinition declaration =
            declarationAt(mapping, segments, 0)
                .orElseThrow(
                    () ->
                        new BsonParseException(
                            "indexSortSourcePaths must select declared root fields for " + key,
                            Optional.empty()));
        if (!String.join(".", segments).equals(key)) {
          throw new BsonParseException(
              "indexSortSourcePaths path does not match sort key " + key, Optional.empty());
        }
        if (!contributesLeaf(declaration)) {
          throw new BsonParseException(
              "indexSortSourcePaths cannot select a container for " + key, Optional.empty());
        }
        selected.merge(key, declaration, FieldDefinition::mergeQueryAliases);
      }
    }
    return Map.copyOf(selected);
  }

  private static Optional<FieldDefinition> declarationAt(
      DocumentFieldDefinition mapping, List<String> keys, int index) {
    var child = mapping.getField(keys.get(index));
    return index == keys.size() - 1
        ? child
        : child
            .flatMap(FieldDefinition::documentFieldDefinition)
            .flatMap(doc -> declarationAt(doc, keys, index + 1));
  }

  /** Traverse in registration order. A literal dotted key is a single BSON component. */
  public static List<List<String>> sourcePaths(DocumentFieldDefinition mapping, String key) {
    var paths = new ArrayList<List<String>>();
    collectSources(mapping, key, new ArrayList<>(), paths);
    return paths;
  }

  private static void collectSources(
      DocumentFieldDefinition mapping,
      String remaining,
      List<String> prefix,
      List<List<String>> paths) {
    mapping
        .fields()
        .forEach(
            (name, field) -> {
              prefix.add(name);
              if (remaining.equals(name)) {
                if (contributesLeaf(field)) {
                  paths.add(List.copyOf(prefix));
                }
              } else if (remaining.startsWith(name + ".")) {
                field
                    .documentFieldDefinition()
                    .ifPresent(
                        child ->
                            collectSources(
                                child, remaining.substring(name.length() + 1), prefix, paths));
              }
              prefix.removeLast();
            });
  }

  // mergeQueryAliases deliberately drops earlier containers. An explicit selection must
  // contribute a leaf even in that position. Validate string/token combinations after merging.
  private static boolean contributesLeaf(FieldDefinition field) {
    return field
        .getAllDefinitions()
        .flatMap(Optional::stream)
        .anyMatch(
            type ->
                type.getType() != FieldTypeDefinition.Type.DOCUMENT
                    && type.getType() != FieldTypeDefinition.Type.EMBEDDED_DOCUMENTS);
  }

  private static Trie<String, FieldDefinition> buildStaticFieldsIndex(
      DocumentFieldDefinition mappings) {
    Trie<String, FieldDefinition> fields = new PatriciaTrie<>();
    SearchIndexDefinition.registerFields(fields, Optional.empty(), mappings);
    return fields;
  }

  static void validateNoScoreFields(Sort sort) throws BsonParseException {
    Set<String> scoreFields =
        sort.getSortFields().stream()
            .filter(f -> f.options() instanceof MetaSortOptions)
            .map(f -> f.field().toString())
            .collect(Collectors.toSet());

    if (!scoreFields.isEmpty()) {
      throw new BsonParseException(
          String.format("Cannot sort on score for fields: %s", scoreFields), Optional.empty());
    }
  }

  /**
   * An {@code embeddedDocument} scope is a query-time concept (it restricts a sort to the matching
   * children of an array per query). It has no meaning on an index-level sort, where {@code
   * LuceneIndexSortFactory} builds an ordinary physical sort that ignores the scope, so reject it
   * here rather than silently accept-and-ignore it. This is independent of any query-side feature
   * gate.
   */
  static void validateNoEmbeddedScope(Sort sort) throws BsonParseException {
    Set<String> scopedFields =
        sort.getSortFields().stream()
            .filter(
                f ->
                    f.options() instanceof UserFieldSortOptions userOptions
                        && userOptions.embeddedScope().isPresent())
            .map(f -> f.field().toString())
            .collect(Collectors.toSet());

    if (!scopedFields.isEmpty()) {
      throw new BsonParseException(
          String.format(
              "embeddedDocument is not supported on an index sort for fields: %s", scopedFields),
          Optional.empty());
    }
  }

  static void validateSortFieldsStaticallyDefined(
      Sort sort, Trie<String, FieldDefinition> staticFields) throws BsonParseException {
    Set<String> undefinedSortFields =
        sort.getSortFields().stream()
            .map(f -> f.field().toString())
            .filter(f -> !staticFields.containsKey(f))
            .collect(Collectors.toSet());

    if (!undefinedSortFields.isEmpty()) {
      throw new BsonParseException(
          String.format("Sort fields: %s are not statically defined", undefinedSortFields),
          Optional.empty());
    }
  }

  /**
   * String-ish types that are not sortable on their own but are acceptable alongside TOKEN. When
   * TOKEN is present, STRING and AUTOCOMPLETE definitions are filtered out before validation.
   */
  private static final ImmutableSet<FieldTypeDefinition.Type> STRING_ISH_NON_SORTABLE_TYPES =
      ImmutableSet.of(FieldTypeDefinition.Type.STRING, FieldTypeDefinition.Type.AUTOCOMPLETE);

  /**
   * Validates that all sort fields have at least one sortable type definition, and that every type
   * definition (after string-ish deduplication) is in {@link
   * FieldDefinition#INDEXING_SORTABLE_TYPES}.
   *
   * <p>String-ish deduplication: if TOKEN is present, STRING and AUTOCOMPLETE definitions are
   * ignored because TOKEN subsumes them for sort purposes.
   */
  static void validateSortFieldsAreSortable(Sort sort, Trie<String, FieldDefinition> staticFields)
      throws BsonParseException {
    // LinkedHashMap preserves insertion order for deterministic error messages.
    Map<String, List<FieldTypeDefinition.Type>> unsortableFields = new LinkedHashMap<>();

    for (MongotSortField sortField : sort.getSortFields()) {
      FieldDefinition fieldDefinition =
          Check.isNotNull(staticFields.get(sortField.field().toString()), "fieldDefinition");

      var types = sortTypes(fieldDefinition);
      if (!areSortable(types)) {
        unsortableFields.put(sortField.field().toString(), types);
      }
    }

    if (!unsortableFields.isEmpty()) {
      throw new BsonParseException(
          String.format(
              "Sort fields are not sortable: %s. Sortable types are: %s",
              unsortableFields, FieldDefinition.INDEXING_SORTABLE_TYPES),
          Optional.empty());
    }
  }

  /** A static replay may introduce an unsortable declaration on a formerly dynamic spelling. */
  public static boolean isSortable(FieldDefinition definition) {
    return areSortable(sortTypes(definition));
  }

  /**
   * Which column a validated key sorts on. All multi-type keys use the same mixed comparator for a
   * given path and sort options. A co-declared string or autocomplete adds no column.
   */
  public static Optional<TypeField> nativeSortColumn(
      FieldPath path, FieldDefinition field, IndexCapabilities capabilities) {
    var columns = ImmutableSet.<TypeField>builder();
    if (field.booleanFieldDefinition().isPresent()
        && capabilities.supportsObjectIdAndBooleanDocValues()) {
      columns.add(TypeField.BOOLEAN);
    }
    if (field.dateFieldDefinition().isPresent()) {
      columns.add(TypeField.DATE_V2);
    }
    if (field.tokenFieldDefinition().isPresent()) {
      columns.add(TypeField.TOKEN);
    }
    if (field.uuidFieldDefinition().isPresent()) {
      columns.add(TypeField.UUID);
    }
    if (field.objectIdFieldDefinition().isPresent()) {
      columns.add(TypeField.OBJECT_ID);
    }
    if (field.numberFieldDefinition().isPresent()) {
      columns.add(
          switch (field.numberFieldDefinition().get().options().representation()) {
            case INT64 -> TypeField.NUMBER_INT64_V2;
            case DOUBLE -> TypeField.NUMBER_DOUBLE_V2;
          });
    }
    var types = columns.build();
    if (types.isEmpty()) {
      throw new IllegalArgumentException("No supported sortable type found for field: " + path);
    }
    return types.size() == 1 ? Optional.of(types.iterator().next()) : Optional.empty();
  }

  private static List<FieldTypeDefinition.Type> sortTypes(FieldDefinition definition) {
    return filterStringishTypes(
        definition
            .getAllDefinitions()
            .flatMap(Optional::stream)
            .map(FieldTypeDefinition::getType)
            .toList());
  }

  private static boolean areSortable(List<FieldTypeDefinition.Type> types) {
    return !types.isEmpty()
        && types.stream().allMatch(FieldDefinition.INDEXING_SORTABLE_TYPES::contains);
  }

  static List<FieldTypeDefinition.Type> filterStringishTypes(List<FieldTypeDefinition.Type> types) {
    boolean hasToken = types.contains(FieldTypeDefinition.Type.TOKEN);
    if (hasToken) {
      return types.stream().filter(t -> !STRING_ISH_NON_SORTABLE_TYPES.contains(t)).toList();
    }
    return types;
  }

  public static void checkSortedIndexEnabled(
      SearchIndexDefinition index, FeatureFlags featureFlags) {
    if (index.getSort().isPresent() && !featureFlags.isEnabled(Feature.SORTED_INDEX)) {
      throw new IllegalArgumentException(
          "Sort configuration is not supported, " + "Feature flag SORTED_INDEX is not enabled.");
    }
  }

  /**
   * Validates that the sort configuration is compatible with the field mappings.
   *
   * @param optionalSort the sort configuration to validate
   * @param mappings the document field mappings
   * @throws BsonParseException if validation fails
   */
  public static void validateSort(Optional<Sort> optionalSort, DocumentFieldDefinition mappings)
      throws BsonParseException {
    if (optionalSort.isEmpty()) {
      return;
    }
    var fields = buildStaticFieldsIndex(mappings);
    fields.putAll(resolveSources(optionalSort.get(), mappings));
    validateSortFields(optionalSort, fields);
  }

  /**
   * Same validation for callers that already hold the resolved static-fields trie, for example the
   * management-command path where the definition is never parsed from BSON. See CLOUDP-459819.
   */
  public static void validateSortFields(
      Optional<Sort> optionalSort, Trie<String, FieldDefinition> staticFields)
      throws BsonParseException {
    if (optionalSort.isEmpty()) {
      return;
    }

    Sort sort = optionalSort.get();

    validateNoScoreFields(sort);
    validateNoEmbeddedScope(sort);
    validateSortFieldsStaticallyDefined(sort, staticFields);
    validateSortFieldsAreSortable(sort, staticFields);
  }
}
