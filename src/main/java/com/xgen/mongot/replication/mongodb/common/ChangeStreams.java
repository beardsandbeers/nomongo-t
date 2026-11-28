package com.xgen.mongot.replication.mongodb.common;

import static com.xgen.mongot.util.Check.checkArg;

import com.google.common.collect.ImmutableList;
import com.mongodb.MongoNamespace;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.OperationType;
import com.mongodb.client.model.changestream.TruncatedArray;
import com.mongodb.client.model.changestream.UpdateDescription;
import com.xgen.mongot.index.definition.FieldDefinitionResolver;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.SearchFieldDefinitionResolver;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.ViewDefinition;
import com.xgen.mongot.util.CollectionUtils;
import com.xgen.mongot.util.FieldPath;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.bson.BsonDocument;
import org.bson.RawBsonDocument;

public class ChangeStreams {

  private static final Pattern ONLY_DIGITS = Pattern.compile("\\d+");

  /**
   * Returns a boolean indicating whether the supplied UpdateDescription contains any fields which
   * are indexed by the supplied IndexDefinition.
   */
  public static boolean updateDescriptionAppliesToIndex(
      UpdateDescription updateDescription,
      IndexDefinition indexDefinition,
      FieldDefinitionResolver fieldDefinitionResolver,
      Optional<ViewDefinition> view) {

    /*
     * If the definition is configured on a view, we can't rely on update description to discard the
     * event. E.g. if a source of synthetic fields added via $addFields is not participating in the
     * mappings, we still need to process the event as its updateDescription won't contain data
     * about the synthetic fields themselves. Similarly, we can have a situation when a previously
     * deleted document got updated so that it now satisfies $match stage - while updateDescription
     * might not contain fields used in $match, we should still make sure the document is
     * re-inserted.
     */
    if (view.isPresent()) {
      return true;
    }

    List<String> removedFields =
        Optional.ofNullable(updateDescription.getRemovedFields()).orElseGet(Collections::emptyList);

    Set<String> updatedFields =
        Optional.ofNullable(updateDescription.getUpdatedFields())
            .map(BsonDocument::keySet)
            .orElseGet(Collections::emptySet);

    Set<String> truncatedArrays =
        Optional.ofNullable(updateDescription.getTruncatedArrays())
            .map(
                arrays -> arrays.stream().map(TruncatedArray::getField).collect(Collectors.toSet()))
            .orElseGet(Collections::emptySet);

    ImmutableList<String> fields =
        CollectionUtils.concat(removedFields, updatedFields, truncatedArrays);

    // Convert all the fields in the UpdateDescription to the field we need to check for being
    // configured to be indexed or stored, and return true if any of the fields are configured.
    Predicate<FieldPath> isUsed =
        path ->
            fieldDefinitionResolver.isUsed(path) || isSearchAutoEmbedPath(indexDefinition, path);
    var disambiguated = updateDescription.getDisambiguatedPaths();
    for (String field : fields) {
      if (disambiguated != null && disambiguated.containsKey(field)) {
        var segments = disambiguated.get(field);
        if (!segments.isArray() || segments.asArray().isEmpty()) {
          return true;
        }
        var keys = new ArrayList<String>();
        for (var segment : segments.asArray()) {
          if (segment.isString()) {
            keys.add(segment.asString().getValue());
          } else if (keys.isEmpty()
              || (!segment.isInt32() && !segment.isInt64())
              || segment.asNumber().longValue() < 0) {
            return true;
          }
        }
        if (keys.isEmpty()) {
          return true;
        }
        FieldPath logical = FieldPath.parse(String.join(".", keys));
        boolean used =
            fieldDefinitionResolver instanceof SearchFieldDefinitionResolver search
                ? search.isUsedBsonPath(keys) || isSearchAutoEmbedPath(indexDefinition, logical)
                : isUsed.test(logical);
        if (used) {
          return true;
        }
      } else {
        // A numeric component can be an array index, a string key, or part of a literal
        // dotted key. Each possible array parent is sufficient to admit its subtree.
        if (possibleUpdatePaths(field).anyMatch(isUsed)
            || (fieldDefinitionResolver instanceof SearchFieldDefinitionResolver search
                && search.hasGeoAncestor(FieldPath.parse(field)))) {
          return true;
        }
      }
    }
    return false;
  }

  /** A numeric component can name an array index, a numeric key or part of a literal dotted key. */
  static Stream<FieldPath> possibleUpdatePaths(String field) {
    var path = FieldPath.parse(field);
    return Stream.concat(
            Stream.of(path),
            path.getPathHierarchy().stream()
                .filter(p -> ONLY_DIGITS.matcher(p.getLeaf()).matches())
                .map(p -> p.getParent().orElse(p)))
        .distinct();
  }

  private static boolean isSearchAutoEmbedPath(
      IndexDefinition indexDefinition, FieldPath updatedFieldPath) {
    if (!(indexDefinition instanceof SearchIndexDefinition searchIndexDefinition)) {
      return false;
    }

    return searchIndexDefinition.getModelNamePerPath().keySet().stream()
        .anyMatch(updatedFieldPath::isDirectRelation);
  }

  /**
   * Renaming collection Y to X can atomically drop collection X if dropTarget is set to true (see
   * SERVER-53478).
   *
   * <p>To identify such an event it is sufficient to compare X to destinationNamespace. If
   * dropTarget was false, the rename operation would have been rejected.
   *
   * <p>This may happen as a result of an $out stage too:
   * https://docs.mongodb.com/v4.2/reference/operator/aggregation/out/index.html#replace-existing-collection
   */
  public static boolean renameCausedCollectionDrop(
      ChangeStreamDocument<RawBsonDocument> event, MongoNamespace collection) {
    checkArg(
        event.getOperationType() == OperationType.RENAME,
        "not a rename event: %s",
        event.getOperationType());

    MongoNamespace destinationNamespace =
        Objects.requireNonNull(
            event.getDestinationNamespace(), "RENAME event did not have a destination namespace");

    // this collection is dropped if some other collection was renamed over its namespace:
    return collection.equals(destinationNamespace);
  }
}
