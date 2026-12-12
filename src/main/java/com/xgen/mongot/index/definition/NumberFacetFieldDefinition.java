package com.xgen.mongot.index.definition;

import com.xgen.mongot.util.bson.parser.BsonDocumentBuilder;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.bson.parser.DocumentParser;
import com.xgen.mongot.util.bson.parser.Field;
import java.util.Optional;
import org.bson.BsonDocument;

/**
 * A NumberFacetFieldDefinition defines how mongot should index numbers for faceting on a single
 * field.
 */
public record NumberFacetFieldDefinition(
    NumericFieldOptions options, Optional<Comparison> facetComparison)
    implements FieldTypeDefinition, NumericFieldDefinition {

  /** Source boundary semantics when a static export omits an active numeric spelling. */
  public enum Comparison {
    BSON,
    MAPPED,
    MAPPED_WITH_DOUBLE_CEILING,
    MAPPED_WITH_DOUBLE_ROUNDING
  }

  private static final Field.Optional<Comparison> FACET_COMPARISON =
      Field.builder("facetComparison")
          .enumField(Comparison.class)
          .asCamelCase()
          .optional()
          .noDefault();

  public NumberFacetFieldDefinition(NumericFieldOptions options) {
    this(options, Optional.empty());
  }

  static NumberFacetFieldDefinition fromBson(DocumentParser parser) throws BsonParseException {
    return new NumberFacetFieldDefinition(
        NumericFieldOptions.fromBson(parser), parser.getField(FACET_COMPARISON).unwrap());
  }

  public static void encodeComparison(BsonDocument mapping, Comparison comparison) {
    mapping.putAll(
        BsonDocumentBuilder.builder().field(FACET_COMPARISON, Optional.of(comparison)).build());
  }

  @Override
  public BsonDocument fieldTypeToBson() {
    var result = this.options.toBson();
    this.facetComparison.ifPresent(comparison -> encodeComparison(result, comparison));
    return result;
  }

  @Override
  public boolean hasSameOptionsAs(NumericFieldDefinition other) {
    return this.options.equals(other.options());
  }

  @Override
  public Type getType() {
    return Type.NUMBER_FACET;
  }
}
