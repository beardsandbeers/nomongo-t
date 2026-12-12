package com.xgen.mongot.config.backup;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.xgen.mongot.util.bson.JsonCodec;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import java.io.IOException;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonValue;

/** Reads the existing Extended JSON files containing Search index definitions. */
public final class IndexConfigJson {
  private IndexConfigJson() {}

  public static BsonDocument parse(String json) throws BsonParseException {
    try {
      return JsonCodec.fromJson(json);
    } catch (BsonParseException original) {
      // The driver interprets a leading "$date", "$oid", etc. as a type tag even in a map
      // of user-supplied names. Older writers already persisted such maps. Recover only in
      // known structural positions and leave value decoding (including UUIDs) to the driver.
      try {
        var mapper =
            JsonMapper.builder()
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .build();
        return decode(mapper.readTree(json), Shape.ENVELOPE).asDocument();
      } catch (IOException | RuntimeException invalid) {
        original.addSuppressed(invalid);
        throw original;
      }
    }
  }

  private enum Shape {
    ENVELOPE,
    MAPPING,
    FIELDS,
    PATHS,
    VALUE;

    Shape child(String key) {
      return switch (this) {
        case ENVELOPE ->
            switch (key) {
              // Catalog, generation, initialization, schema update, seed and journal wrappers.
              case "entries",
                  "indexes",
                  "stagedIndexes",
                  "deletedIndexes",
                  "initializations",
                  "schemas",
                  "updates",
                  "definition",
                  "generation",
                  "source",
                  "target",
                  "index",
                  "typeSets" ->
                  ENVELOPE;
              case "mappings", "types" -> MAPPING;
              case "sort", "indexSortSourcePaths" -> PATHS;
              default -> VALUE;
            };
        case MAPPING -> key.equals("fields") || key.equals("multi") ? FIELDS : VALUE;
        case FIELDS -> MAPPING;
        case PATHS, VALUE -> VALUE;
      };
    }
  }

  private static BsonValue decode(JsonNode node, Shape shape) {
    if (shape == Shape.VALUE || !node.isContainerNode()) {
      // The array lets the driver decode a single value of any BSON type.
      return BsonArray.parse("[" + node + "]").get(0);
    }
    if (node.isArray()) {
      var array = new BsonArray();
      node.forEach(child -> array.add(decode(child, shape)));
      return array;
    }
    var document = new BsonDocument();
    node.properties()
        .forEach(
            entry ->
                document.put(
                    entry.getKey(), decode(entry.getValue(), shape.child(entry.getKey()))));
    return document;
  }
}
