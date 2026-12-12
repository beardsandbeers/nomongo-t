package com.xgen.mongot.index.query.aggregation;

import com.xgen.mongot.index.definition.FieldTypeDefinition;
import com.xgen.mongot.index.definition.NumericFieldDefinition;
import com.xgen.mongot.index.definition.NumericFieldOptions;
import com.xgen.mongot.index.definition.NumericFieldOptions.Representation;
import com.xgen.mongot.index.lucene.field.FieldName.TypeField;
import com.xgen.mongot.index.lucene.util.LuceneDoubleConversionUtils;
import org.bson.BsonNumber;
import org.bson.BsonValue;

/**
 * Encodes boundary BSON values into the stored doc-values long space so that boundary edges and
 * stored doc values are directly comparable.
 *
 * <p>The field's numeric options determine how to convert boundaries to its representation. The
 * physical column type selects its sortable encoding.
 */
public final class BoundaryEncoder {

  private BoundaryEncoder() {}

  /** Encodes a boundary for a V2 aggregation column. */
  static long encode(BsonValue boundary, FieldTypeDefinition fieldDefinition, TypeField typeField) {
    return encode(
        boundary,
        fieldDefinition,
        typeField,
        fieldDefinition instanceof NumericFieldDefinition numeric
            && numeric.options().indexesIntegersAsDoubles());
  }

  static long encode(
      BsonValue boundary,
      FieldTypeDefinition fieldDefinition,
      TypeField typeField,
      boolean roundIntegerOperands) {
    if (boundary.isDateTime()) {
      return boundary.asDateTime().getValue();
    }
    BsonNumber number = boundary.asNumber();
    NumericFieldOptions options = numericOptions(fieldDefinition);
    if (typeField != TypeField.NUMBER_INT64_V2 && typeField != TypeField.NUMBER_DOUBLE_V2) {
      throw new IllegalArgumentException("not a V2 numeric boundary field type: " + typeField);
    }
    if (options.representation() == Representation.DOUBLE) {
      return encodeDoubleBoundary(number, typeField, roundIntegerOperands);
    }
    return switch (number.getBsonType()) {
      case INT32, INT64 -> number.longValue();
      // V2 maps NaN to Long.MIN_VALUE. The cast saturates infinity and overflow.
      case DOUBLE ->
          Double.isNaN(number.doubleValue()) ? Long.MIN_VALUE : (long) number.doubleValue();
      default ->
          throw new IllegalArgumentException("non-numeric boundary: " + number.getBsonType());
    };
  }

  /** Encodes either edge of a half-open bucket for ordinary facets and aggregation groups. */
  public static long encodeDoubleBoundary(
      BsonNumber boundary, TypeField type, boolean roundIntegerOperands) {
    double value =
        switch (boundary.getBsonType()) {
          // If the column can contain an integer rounded at index time, apply the same conversion
          // to the boundary. Otherwise the first admissible stored double is its ceiling.
          case INT32, INT64 ->
              roundIntegerOperands
                  ? boundary.doubleValue()
                  : LuceneDoubleConversionUtils.ceilingDouble(boundary.longValue());
          case DOUBLE -> boundary.doubleValue();
          default ->
              throw new IllegalArgumentException("non-numeric boundary: " + boundary.getBsonType());
        };
    return switch (type) {
      case NUMBER_DOUBLE_V2 -> LuceneDoubleConversionUtils.toMqlSortableLong(value);
      case NUMBER_DOUBLE_FACET -> LuceneDoubleConversionUtils.toLong(value);
      default -> throw new IllegalArgumentException("not a double boundary field type: " + type);
    };
  }

  /**
   * Whether the top range's upper edge is inclusive -- true only in the INT64-representation
   * overflow case (a double boundary &gt; Long.MAX_VALUE), so values that cap to Long.MAX_VALUE
   * (huge / +Inf) land in the top bucket. Same predicate as {@code
   * LuceneFacetContext.isOverflowingDouble}.
   */
  static boolean lastEdgeInclusive(BsonValue lastBoundary, FieldTypeDefinition fieldDefinition) {
    // isDouble() is checked first so date fields (non-numeric definitions) short-circuit to false
    // without consulting numericOptions.
    return lastBoundary.isDouble()
        && numericOptions(fieldDefinition).representation() == Representation.INT64
        && lastBoundary.asDouble().getValue() >= 0x1.0p63;
  }

  /** Numeric representation read from the resolved field definition's options. */
  private static NumericFieldOptions numericOptions(FieldTypeDefinition fieldDefinition) {
    if (fieldDefinition instanceof NumericFieldDefinition numeric) {
      return numeric.options();
    }
    throw new IllegalArgumentException(
        "not a numeric boundary field: " + fieldDefinition.getType());
  }
}
