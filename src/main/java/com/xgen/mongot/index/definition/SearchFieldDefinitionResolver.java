package com.xgen.mongot.index.definition;

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.definition.NumericFieldOptions.Representation;
import com.xgen.mongot.index.path.string.StringMultiFieldPath;
import com.xgen.mongot.index.path.string.StringPath;
import com.xgen.mongot.index.version.IndexCapabilities;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.util.FieldPath;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * FieldDefinitionResolver retrieves the correct FieldDefinition for a combination of path +
 * embeddedRoot by checking to see if there exists a statically defined FieldDefinition else
 * defaulting to the IndexFormatVersion-specific dynamic FieldDefinition.
 */
public class SearchFieldDefinitionResolver implements FieldDefinitionResolver {

  public final SearchIndexDefinition indexDefinition;
  public final SearchIndexCapabilities indexCapabilities;

  private final VectorDimensions vectorDimensions;

  private final Supplier<Set<FieldPath>> legacyFacetPaths =
      Suppliers.memoize(this::findLegacyFacetPaths);

  private Set<FieldPath> findLegacyFacetPaths() {
    return this.indexDefinition
        .getStaticFieldDefinitionsOfType(
            field ->
                field
                    .numberFacetFieldDefinition()
                    .map(FieldTypeDefinition::getType)
                    .or(() -> field.stringFacetFieldDefinition().map(FieldTypeDefinition::getType))
                    .or(() -> field.dateFacetFieldDefinition().map(FieldTypeDefinition::getType)))
        .stream()
        .map(Map.Entry::getKey)
        .filter(path -> path.contains("."))
        .map(FieldPath::parse)
        .collect(Collectors.toUnmodifiableSet());
  }

  public boolean needsFacetAliasColumns() {
    return this.legacyFacetPaths.get().stream()
        .anyMatch(
            path ->
                needsTokenFacetAliasColumn(path)
                    || needsNumberFacetAliasColumn(path, Representation.INT64)
                    || needsNumberFacetAliasColumn(path, Representation.DOUBLE)
                    || needsLegacyNumberFacetAliasColumn(path, Representation.INT64)
                    || needsLegacyNumberFacetAliasColumn(path, Representation.DOUBLE)
                    || needsLegacyDateFacetAliasColumn(path));
  }

  public boolean hasFacetAliasColumns() {
    return this.indexDefinition.getMappingVersion()
        == SearchIndexDefinition.MappingVersion.FACET_ALIASES;
  }

  public boolean needsNumberFacetAliasColumn(FieldPath path, Representation representation) {
    var logical = canonicalQueryPath(path);
    if (!this.legacyFacetPaths.get().contains(logical)) {
      return false;
    }
    var contributors =
        getQueryFieldDefinitions(logical, Optional.empty()).stream()
            .filter(
                field ->
                    field
                        .numberFieldDefinition()
                        .filter(number -> number.options().representation() == representation)
                        .isPresent())
            .toList();
    return contributors.stream().anyMatch(SearchFieldDefinitionResolver::usesLegacyNumberFacet)
        && contributors.stream().anyMatch(field -> !usesLegacyNumberFacet(field));
  }

  public boolean needsLegacyNumberFacetAliasColumn(FieldPath path, Representation representation) {
    var logical = canonicalQueryPath(path);
    return this.legacyFacetPaths.get().contains(logical)
        && getQueryFieldDefinitions(logical, Optional.empty()).stream()
                .filter(SearchFieldDefinitionResolver::usesLegacyNumberFacet)
                .filter(
                    field ->
                        field.numberFacetFieldDefinition().orElseThrow().options().representation()
                            == representation)
                .limit(2)
                .count()
            == 2;
  }

  public boolean needsLegacyDateFacetAliasColumn(FieldPath path) {
    var logical = canonicalQueryPath(path);
    return this.legacyFacetPaths.get().contains(logical)
        && getQueryFieldDefinitions(logical, Optional.empty()).stream()
                .filter(
                    field ->
                        field.dateFacetFieldDefinition().isPresent()
                            && field.dateFieldDefinition().isEmpty())
                .limit(2)
                .count()
            == 2;
  }

  public boolean needsTokenFacetAliasColumn(FieldPath path) {
    var logical = canonicalQueryPath(path);
    if (!this.legacyFacetPaths.get().contains(logical)) {
      return false;
    }
    var contributors =
        getQueryFieldDefinitions(logical, Optional.empty()).stream()
            .filter(field -> field.tokenFieldDefinition().isPresent())
            .toList();
    return contributors.stream().anyMatch(field -> field.stringFacetFieldDefinition().isPresent())
        && contributors.stream().anyMatch(field -> field.stringFacetFieldDefinition().isEmpty());
  }

  public static boolean usesLegacyNumberFacet(FieldDefinition field) {
    return field
        .numberFacetFieldDefinition()
        .filter(
            legacy ->
                field
                    .numberFieldDefinition()
                    .filter(number -> number.hasSameOptionsAs(legacy))
                    .isEmpty())
        .isPresent();
  }

  public boolean hasTypeSetVectorFields() {
    return this.indexDefinition.hasTypeSetVectorFields();
  }

  public VectorDimensions vectorDimensions() {
    return this.vectorDimensions;
  }

  public SearchFieldDefinitionResolver(
      SearchIndexDefinition indexDefinition,
      IndexFormatVersion indexFormatVersion,
      VectorDimensions vectorDimensions) {
    this.indexDefinition = indexDefinition;
    this.indexCapabilities = indexDefinition.getIndexCapabilities(indexFormatVersion);
    this.vectorDimensions = vectorDimensions;
  }

  SearchFieldDefinitionResolver(
      SearchIndexDefinition indexDefinition, IndexFormatVersion indexFormatVersion) {
    this(indexDefinition, indexFormatVersion, new VectorDimensions());
  }

  public Optional<FieldDefinition> getFieldDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    return embeddedRoot
        .flatMap(
            rootPath ->
                this.indexDefinition
                    .getMappings()
                    .fieldHierarchyContext()
                    .getFieldDefinition(path, rootPath))
        .or(() -> resolveFieldDefinition(path, embeddedRoot));
  }

  public Optional<StringFieldDefinition> getStringFieldDefinition(
      StringPath stringPath, Optional<FieldPath> embeddedRoot) {
    return getStringFieldDefinition(stringPath, embeddedRoot, ignored -> true);
  }

  public Optional<StringFieldDefinition> getStringFieldDefinition(
      StringPath stringPath,
      Optional<FieldPath> embeddedRoot,
      Predicate<StringFieldDefinition> matches) {
    return getQueryFieldDefinition(
        stringPath.getBaseFieldPath(),
        embeddedRoot,
        field ->
            field
                .stringFieldDefinition()
                .flatMap(
                    string ->
                        stringPath.isField()
                            ? Optional.of(string)
                            : string.getMultiDefinition(stringPath.asMultiField().getMulti()))
                .filter(matches));
  }

  public List<StringFieldDefinition.Layout> stringLayouts(
      StringPath path, Optional<FieldPath> root) {
    if (!usesBsonPathLayout() || !path.getBaseFieldPath().toString().contains(".")) {
      return List.of();
    }
    return getQueryFieldDefinitions(path.getBaseFieldPath(), root).stream()
        .flatMap(field -> field.stringFieldDefinition().stream())
        .flatMap(
            base ->
                (path.isField()
                        ? Optional.of(base)
                        : base.getMultiDefinition(path.asMultiField().getMulti()))
                    .stream())
        .map(StringFieldDefinition::layout)
        .distinct()
        .toList();
  }

  /** Static replay can retain phrase validation even when all surviving layouts lack positions. */
  public boolean allowsEmptyPhrase(StringPath path, Optional<FieldPath> root) {
    return getStringFieldDefinition(path, root, StringFieldDefinition::emptyPhrasePositions)
        .isPresent();
  }

  public boolean usesBsonPathLayout() {
    return this.indexDefinition.getMappingVersion().usesBsonPathLayout();
  }

  public boolean hasAmbiguousLegacyMultiStorage(
      StringMultiFieldPath path, Optional<FieldPath> root) {
    if (usesBsonPathLayout()
        || !path.getFieldPath().toString().contains(".")
        || !storesMultiInBase(path, root)) {
      return false;
    }
    return getQueryFieldDefinitions(path.getFieldPath(), root).stream()
        .flatMap(field -> field.stringFieldDefinition().stream())
        .filter(StringFieldDefinition::storeFlag)
        .anyMatch(
            base ->
                base.getMultiDefinition(path.getMulti())
                    .filter(StringFieldDefinition::storeFlag)
                    .isEmpty());
  }

  public boolean needsHighlightProjection(StringPath path, Optional<FieldPath> root) {
    if (!usesBsonPathLayout() || !path.getBaseFieldPath().toString().contains(".")) {
      return false;
    }
    return getQueryFieldDefinitions(path.getBaseFieldPath(), root).stream()
            .flatMap(field -> field.stringFieldDefinition().stream())
            .flatMap(
                base ->
                    (path.isField()
                            ? Optional.of(base)
                            : base.getMultiDefinition(path.asMultiField().getMulti()))
                        .stream())
            .map(StringFieldDefinition::storeFlag)
            .distinct()
            .limit(2)
            .count()
        == 2;
  }

  public boolean needsSeparateMultiStorage(StringMultiFieldPath path, Optional<FieldPath> root) {
    if (!usesBsonPathLayout() || !path.getFieldPath().toString().contains(".")) {
      return false;
    }
    var bases =
        getQueryFieldDefinitions(path.getFieldPath(), root).stream()
            .flatMap(field -> field.stringFieldDefinition().stream())
            .distinct()
            .toList();
    // Every stored base occurrence must be eligible for the same multi, in the same order.
    return bases.size() > 1;
  }

  /**
   * Check the base and multi on the same BSON declaration: unrelated aliases can each supply one.
   */
  public boolean storesMultiInBase(StringMultiFieldPath multi, Optional<FieldPath> root) {
    if (needsSeparateMultiStorage(multi, root)) {
      return false;
    }
    var path = multi.getFieldPath();
    Function<FieldDefinition, Optional<StringFieldDefinition>> stored =
        field ->
            field
                .stringFieldDefinition()
                .filter(StringFieldDefinition::storeFlag)
                .flatMap(base -> base.getMultiDefinition(multi.getMulti()))
                .filter(StringFieldDefinition::storeFlag);
    if (root.isPresent() || path.isNested()) {
      return findAlias(path, root, stored).isPresent();
    }
    return getFieldDefinition(path, root).flatMap(stored).isPresent();
  }

  @Override
  public boolean roundsIntegerOperandsForDoubleColumn(FieldPath path, Optional<FieldPath> scope) {
    return hasFrozenRoundedDoublePath(path, scope)
        || getQueryFieldDefinitions(path, scope).stream()
            .flatMap(field -> field.numberFieldDefinition().stream())
            .anyMatch(number -> number.options().indexesIntegersAsDoubles());
  }

  public boolean hasFrozenRoundedDoublePath(FieldPath path, Optional<FieldPath> scope) {
    return hasFrozenNumericPath(
        this.indexDefinition.getMappings().roundedDoublePaths(), path, scope);
  }

  public boolean hasFrozenExactDoubleFacetPath(FieldPath path, Optional<FieldPath> scope) {
    return hasFrozenNumericPath(
        this.indexDefinition.getMappings().exactDoubleFacetPaths(), path, scope);
  }

  /**
   * The source allowed numeric reads at this path, but no modern numeric column survived export.
   */
  public boolean hasEmptyNumericPath(FieldPath path, Optional<FieldPath> scope) {
    return hasFrozenNumericPath(
        this.indexDefinition.getMappings().emptyNumericPaths(), path, scope);
  }

  /** The source facet read several columns at this root path, and export kept only one. */
  public boolean hasMultiColumnFacetPath(FieldPath path) {
    return hasFrozenNumericPath(
        this.indexDefinition.getMappings().multiColumnFacetPaths(), path, Optional.empty());
  }

  private static boolean hasFrozenNumericPath(
      Set<DocumentFieldDefinition.NumericPath> frozen, FieldPath path, Optional<FieldPath> scope) {
    return !frozen.isEmpty()
        && frozen.contains(
            new DocumentFieldDefinition.NumericPath(
                path.toString(), scope.map(FieldPath::toString)));
  }

  /** Only the active modern facet spellings contribute to its double column. */
  public boolean roundsModernDoubleFacetOperands(FieldPath path, Optional<FieldPath> scope) {
    return hasFrozenRoundedDoublePath(path, scope)
        || getQueryFieldDefinitions(path, scope).stream()
            .anyMatch(field -> contributesRoundedModernDoubleFacet(field, scope));
  }

  public static boolean contributesRoundedModernDoubleFacet(
      FieldDefinition field, Optional<FieldPath> scope) {
    return (scope.isPresent() || !usesLegacyNumberFacet(field))
        && field
            .numberFieldDefinition()
            .filter(number -> number.options().indexesIntegersAsDoubles())
            .isPresent();
  }

  /** Integer points/DocValues may also contain rounded doubles from another BSON spelling. */
  public boolean hasIntegerJoinContributor(FieldPath path) {
    return getQueryFieldDefinitions(path, Optional.empty()).stream()
        .flatMap(field -> field.numberFieldDefinition().stream())
        .anyMatch(NumberFieldDefinition::indexesIntegerJoinKeys);
  }

  public boolean hasEmptyIntegerJoin(FieldPath path) {
    return this.indexDefinition.getMappings().emptyIntegerJoinPaths().contains(path.toString());
  }

  public boolean hasLossyIntegerContributor(FieldPath path) {
    return path.toString().contains(".") && indexesDoublesAsInt64(path, Optional.empty());
  }

  @Override
  public boolean indexesDoublesAsInt64(FieldPath path, Optional<FieldPath> scope) {
    return getQueryFieldDefinitions(path, scope).stream()
        .flatMap(field -> field.numberFieldDefinition().stream())
        .anyMatch(
            number ->
                number.options().representation() == NumericFieldOptions.Representation.INT64
                    && number.options().indexDoubles());
  }

  public boolean usesExactNumericOrder(FieldPath path, Optional<FieldPath> root) {
    return numericComparison(path, root)
        .filter(rule -> rule == NumberFieldDefinition.Comparison.BSON)
        .isPresent();
  }

  public boolean usesExactNumericBoundaries(FieldPath path, Optional<FieldPath> root) {
    return numericComparison(path, root).isPresent();
  }

  public Optional<NumberFieldDefinition.Comparison> numericComparison(
      FieldPath path, Optional<FieldPath> root) {
    var explicit =
        getQueryFieldDefinition(
            path,
            root,
            field -> field.numberFieldDefinition().flatMap(NumberFieldDefinition::comparison));
    if (explicit.isPresent() || !hasBothNumericRepresentations(path, root)) {
      return explicit;
    }
    if (usesBsonPathLayout()) {
      return Optional.of(NumberFieldDefinition.Comparison.BSON);
    }
    // Record what this older generation actually reads. Static replay can otherwise select the
    // opposite scalar column or switch the order of large adjacent int64 and double sort keys.
    return getQueryFieldDefinition(path, root, FieldDefinition::numberFieldDefinition)
        .map(
            number ->
                number.options().representation() == NumericFieldOptions.Representation.INT64
                    ? NumberFieldDefinition.Comparison.LEGACY_INT64
                    : NumberFieldDefinition.Comparison.LEGACY_DOUBLE);
  }

  /** Both physical number columns may be populated by different BSON spellings of a dotted path. */
  public boolean hasBothNumericRepresentations(FieldPath path, Optional<FieldPath> root) {
    if (!path.toString().contains(".")) {
      return false;
    }
    return getQueryFieldDefinitions(path, root).stream()
            .flatMap(field -> field.numberFieldDefinition().stream())
            .map(number -> number.options().representation())
            .distinct()
            .limit(2)
            .count()
        == 2;
  }

  /** A query or change event carries a dotted name and can refer to multiple BSON spellings. */
  public <T> Optional<T> getQueryFieldDefinition(
      FieldPath path,
      Optional<FieldPath> embeddedRoot,
      Function<FieldDefinition, Optional<T>> select) {
    var logical = canonicalQueryPath(path);
    var scope = embeddedRoot.map(SearchFieldDefinitionResolver::canonicalQueryPath);
    return getFieldDefinition(logical, scope)
        .flatMap(select)
        .or(() -> findAlias(logical, scope, select));
  }

  /** Resolves ancestors in a public Search path, including names visited as literal BSON keys. */
  public static FieldPath canonicalQueryPath(FieldPath path) {
    if (path.toString().contains(".")) {
      for (var component : path.getPathHierarchy()) {
        if (component.getLeaf().contains(".")) {
          return FieldPath.parse(path.toString());
        }
      }
    }
    return path;
  }

  /**
   * Fetches the EmbeddedDocumentsFieldDefinition for an embeddedRoot if present, empty if not
   *
   * @param embeddedRoot EmbeddedRoot path
   * @return EmbeddedDocumentsFieldDefinition
   */
  public Optional<EmbeddedDocumentsFieldDefinition> getEmbeddedDocumentsFieldDefinition(
      FieldPath embeddedRoot) {
    return Optional.ofNullable(
        this.indexDefinition
            .getFieldHierarchyContext()
            .getEmbeddedFieldDefinitionByEmbeddedRoot()
            .get(embeddedRoot));
  }

  /** MongoDB supplied exact string components and identified array indexes separately. */
  public boolean isUsedBsonPath(List<String> keys) {
    return isUsedBsonPath(this.indexDefinition.getMappings(), keys, 0)
        || this.indexDefinition
            .getStoredSource()
            .isPathToStored(FieldPath.parse(String.join(".", keys)));
  }

  private boolean isUsedBsonPath(HierarchicalFieldDefinition parent, List<String> keys, int index) {
    if (parent instanceof EmbeddedDocumentsFieldDefinition embedded
        && embedded.storedSourceDefinition().isPresent()
        && embedded
            .storedSourceDefinition()
            .get()
            .isPathToStored(
                FieldPath.fromParts(keys.subList(index, keys.size()).toArray(String[]::new)))) {
      return true;
    }
    var field = parent.getField(keys.get(index)).or(() -> getDynamicFieldDefinition(parent));
    if (field.isEmpty()) {
      return false;
    }
    if (index + 1 == keys.size() || field.get().geoFieldDefinition().isPresent()) {
      return true;
    }
    return field
            .get()
            .documentFieldDefinition()
            .filter(child -> isUsedBsonPath(child, keys, index + 1))
            .isPresent()
        || field
            .get()
            .embeddedDocumentsFieldDefinition()
            .filter(child -> isUsedBsonPath(child, keys, index + 1))
            .isPresent();
  }

  @Override
  public boolean isUsed(FieldPath path) {
    return getQueryFieldDefinition(path, Optional.empty(), Optional::of).isPresent()
        || this.indexDefinition
            .getMappings()
            .fieldHierarchyContext()
            .getEmbeddedDocumentsRelativeRoots()
            .stream()
            .anyMatch(
                embeddedRoot ->
                    getQueryFieldDefinition(path, Optional.of(embeddedRoot), Optional::of)
                        .isPresent())
        || this.indexDefinition.getStoredSource().isPathToStored(path)
        || path.ancestorPaths()
            .anyMatch(
                prefix -> {
                  var scopes = this.indexDefinition.embeddedScopes(prefix.toString());
                  if (scopes.isEmpty()) {
                    return false;
                  }
                  var relative =
                      FieldPath.parse(path.toString().substring(prefix.toString().length() + 1));
                  return scopes.stream()
                      .flatMap(scope -> scope.mapping().storedSourceDefinition().stream())
                      .anyMatch(stored -> stored.isPathToStored(relative));
                });
  }

  @Override
  public Optional<VectorFieldSpecification> getVectorFieldSpecification(FieldPath path) {
    return getVectorFieldSpecification(path, Optional.empty());
  }

  public Optional<VectorFieldSpecification> getVectorFieldSpecification(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    var field = getFieldDefinition(path, embeddedRoot);
    var explicit = field.flatMap(FieldDefinition::vectorFieldSpecification);
    return explicit.or(
        () ->
            getTypeSetVectorRule(path, embeddedRoot)
                .flatMap(rule -> rule.resolve(() -> this.vectorDimensions.get(path))));
  }

  /** The static Search vector encoding takes precedence for all spellings of a dotted field. */
  public Optional<VectorFieldSpecification> getExplicitSearchVectorSpecification(FieldPath path) {
    return getFieldDefinition(path, Optional.empty())
        .flatMap(FieldDefinition::searchIndexVectorFieldDefinition)
        .map(SearchIndexVectorFieldDefinition::specification);
  }

  public Optional<TypeSetVectorFieldDefinition> getTypeSetVectorRule(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    if (embeddedRoot.isPresent() || !hasTypeSetVectorFields()) {
      return Optional.empty();
    }
    var canonical = getFieldDefinition(path, embeddedRoot);
    if (canonical.flatMap(FieldDefinition::vectorFieldSpecification).isPresent())
      return Optional.empty();
    return canonical
        .flatMap(FieldDefinition::typeSetVectorFieldDefinition)
        .or(() -> findAlias(path, embeddedRoot, FieldDefinition::typeSetVectorFieldDefinition));
  }

  public boolean hasGeoField(FieldPath path, Optional<FieldPath> embeddedRoot, boolean shapes) {
    Function<FieldDefinition, Optional<GeoFieldDefinition>> select =
        field -> field.geoFieldDefinition().filter(geo -> !shapes || geo.indexShapes());
    return getQueryFieldDefinition(path, embeddedRoot, select).isPresent();
  }

  /** A change below a GeoJSON field can change the value indexed for the whole field. */
  public boolean hasGeoAncestor(FieldPath path) {
    return path.ancestorPaths()
        .anyMatch(
            ancestor ->
                hasGeoField(ancestor, Optional.empty(), false)
                    || this.indexDefinition
                        .getMappings()
                        .fieldHierarchyContext()
                        .getEmbeddedDocumentsRelativeRoots()
                        .stream()
                        .anyMatch(root -> hasGeoField(ancestor, Optional.of(root), false)));
  }

  /** Enumerates the declarations that can receive this public dotted path during BSON traversal. */
  public List<FieldDefinition> getQueryFieldDefinitions(FieldPath path, Optional<FieldPath> root) {
    return getFieldContributors(this.indexDefinition, path, root, true);
  }

  public static List<FieldDefinition> getExplicitFieldDefinitions(
      SearchIndexDefinition index, FieldPath path, Optional<FieldPath> root) {
    return getFieldContributors(index, path, root, false);
  }

  private static List<FieldDefinition> getFieldContributors(
      SearchIndexDefinition index,
      FieldPath path,
      Optional<FieldPath> root,
      boolean includeDynamic) {
    var fields = new ArrayList<FieldDefinition>();
    String dotted = path.toString();
    if (root.isEmpty()) {
      collectContributors(index, index.getMappings(), dotted, fields, includeDynamic);
    } else {
      String prefix = root.get() + ".";
      if (dotted.startsWith(prefix)) {
        for (var scope : index.embeddedScopes(root.get().toString())) {
          collectContributors(
              index, scope.mapping(), dotted.substring(prefix.length()), fields, includeDynamic);
        }
      }
    }
    return List.copyOf(fields);
  }

  private <T> Optional<T> findAlias(
      FieldPath path, Optional<FieldPath> root, Function<FieldDefinition, Optional<T>> select) {
    if (root.isEmpty() && !path.toString().contains(".")) {
      return Optional.empty();
    }
    return getQueryFieldDefinitions(path, root).stream()
        .map(select)
        .flatMap(Optional::stream)
        .findFirst();
  }

  private static void collectContributors(
      SearchIndexDefinition index,
      HierarchicalFieldDefinition parent,
      String remaining,
      List<FieldDefinition> fields,
      boolean includeDynamic) {
    if (parent.fields().isEmpty()) {
      if (includeDynamic) {
        index.getDynamicFieldDefinition(parent).ifPresent(fields::add);
      }
      return;
    }
    var whole = parent.getField(remaining);
    whole.ifPresent(fields::add);
    @Var boolean implicitDocument = false;
    for (int end = remaining.lastIndexOf('.');
        end >= 0;
        end = remaining.lastIndexOf('.', end - 1)) {
      var prefix = parent.getField(remaining.substring(0, end));
      if (prefix.isEmpty()) {
        implicitDocument = true;
      } else if (prefix.get().documentFieldDefinition().isPresent()) {
        collectContributors(
            index,
            prefix.get().documentFieldDefinition().get(),
            remaining.substring(end + 1),
            fields,
            includeDynamic);
      }
    }
    if (!includeDynamic) {
      return;
    }
    var dynamic = index.getDynamicFieldDefinition(parent);
    if (whole.isEmpty()
        || (implicitDocument
            && dynamic.flatMap(FieldDefinition::documentFieldDefinition).isPresent())) {
      dynamic.ifPresent(fields::add);
    }
  }

  public IndexCapabilities getIndexCapabilities() {
    return this.indexCapabilities;
  }

  /**
   * Returns the correct <code>dynamic</code> {@link FieldDefinition} based on the {@link
   * DynamicDefinition} supplied.
   */
  public Optional<FieldDefinition> getDynamicFieldDefinition(
      HierarchicalFieldDefinition hierarchicalFieldDefinition) {
    return this.indexDefinition.getDynamicFieldDefinition(hierarchicalFieldDefinition);
  }

  private Optional<FieldDefinition> resolveFieldDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    Optional<FieldDefinition> staticDefinition = getStaticDefinition(path, embeddedRoot);
    if (staticDefinition.isPresent()) {
      return staticDefinition;
    }

    // The path is not statically configured, so we need to see if it is dynamically configured.
    // Find the closest ancestor (starting with the parent) that has a configured FieldDefinition.
    Optional<FieldDefinition> optionalAncestorDefinition =
        path.ancestorPaths()
            .map(ancestorPath -> getStaticDefinition(ancestorPath, embeddedRoot))
            .flatMap(Optional::stream)
            .findFirst();

    // If we didn't find an ancestor of the path, fall back to the root mappings.
    if (optionalAncestorDefinition.isEmpty()) {
      if (embeddedRoot.isEmpty()) {
        return getDynamicFieldDefinition(this.indexDefinition.getMappings());
      }

      return Optional.ofNullable(
              this.indexDefinition
                  .getMappings()
                  .fieldHierarchyContext()
                  .getRootFields()
                  .get(embeddedRoot.get()))
          .flatMap(FieldDefinition::embeddedDocumentsFieldDefinition)
          .flatMap(this::getDynamicFieldDefinition);
    }

    FieldDefinition ancestorDefinition = optionalAncestorDefinition.get();
    Optional<DocumentFieldDefinition> optionalDocumentDefinition =
        ancestorDefinition.documentFieldDefinition();

    // If the statically configured ancestor was not configured to be a document, then this field
    // should not be resolved.
    if (optionalDocumentDefinition.isEmpty()) {
      return Optional.empty();
    }

    // Finally, if we found a statically configured ancestor which is configured to be a document,
    // check whether it is configured to have its children be dynamically discovered.
    DocumentFieldDefinition documentDefinition = optionalDocumentDefinition.get();
    return getDynamicFieldDefinition(documentDefinition);
  }

  private Optional<FieldDefinition> getStaticDefinition(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    if (embeddedRoot.isPresent()) {
      return this.indexDefinition
          .getMappings()
          .fieldHierarchyContext()
          .getFieldDefinition(path, embeddedRoot.get());
    }

    return Optional.ofNullable(this.indexDefinition.getStaticFields().get(path.toString()));
  }

  public ImmutableMap<String, FieldDefinition> getFields() {
    return this.indexDefinition.getMappings().fields();
  }
}
