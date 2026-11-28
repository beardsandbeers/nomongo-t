package com.xgen.mongot.index.definition;

import com.xgen.mongot.util.bson.parser.BsonDocumentBuilder;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.bson.parser.DocumentParser;
import com.xgen.mongot.util.bson.parser.Field;
import java.util.Optional;
import org.bson.BsonDocument;

/** A NumberFieldDefinition defines how mongot should index numbers for a single field. */
public record NumberFieldDefinition(NumericFieldOptions options, Optional<Comparison> comparison)
    implements FieldTypeDefinition, NumericFieldDefinition {
  public enum Comparison {
    BSON,
    LEGACY_INT64,
    LEGACY_DOUBLE;

    public Optional<NumericFieldOptions.Representation> legacyScoreColumn() {
      return switch (this) {
        case BSON -> Optional.empty();
        case LEGACY_INT64 -> Optional.of(NumericFieldOptions.Representation.INT64);
        case LEGACY_DOUBLE -> Optional.of(NumericFieldOptions.Representation.DOUBLE);
      };
    }
  }

  private static final Field.Optional<Comparison> COMPARISON =
      Field.builder("numericComparison")
          .enumField(Comparison.class)
          .asCamelCase()
          .optional()
          .noDefault();

  public NumberFieldDefinition(NumericFieldOptions options) {
    this(options, Optional.empty());
  }

  static NumberFieldDefinition fromBson(DocumentParser parser) throws BsonParseException {
    return new NumberFieldDefinition(
        NumericFieldOptions.fromBson(parser), parser.getField(COMPARISON).unwrap());
  }

  @Override
  public BsonDocument fieldTypeToBson() {
    var result = this.options.toBson();
    if (this.comparison.isPresent()) {
      result.putAll(BsonDocumentBuilder.builder().field(COMPARISON, this.comparison).build());
    }
    return result;
  }

  @Override
  public boolean hasSameOptionsAs(NumericFieldDefinition other) {
    return this.options.equals(other.options());
  }

  public boolean indexesIntegerJoinKeys() {
    return this.options.representation() == NumericFieldOptions.Representation.INT64
        && this.options.indexIntegers()
        && !this.options.indexDoubles();
  }

  @Override
  public Type getType() {
    return Type.NUMBER;
  }
}
