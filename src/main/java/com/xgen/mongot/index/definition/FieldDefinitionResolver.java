package com.xgen.mongot.index.definition;

import com.xgen.mongot.util.FieldPath;
import java.util.Optional;

public interface FieldDefinitionResolver {

  /**
   * Returns true if the provided path is indexed or is a part of path to an indexed node. For
   * example if path "a.b.c" is indexed as a certain type, paths "a", "a.b" and "a.b.c" are used.
   */
  boolean isUsed(FieldPath path);

  /** Whether to round integer operands when querying this path’s double column. */
  default boolean roundsIntegerOperandsForDoubleColumn(
      FieldPath path, Optional<FieldPath> embeddedRoot) {
    // Vector filters store BSON integers in the integer column.
    return false;
  }

  /** Whether this path can store a BSON double in its int64 column. */
  default boolean indexesDoublesAsInt64(FieldPath path, Optional<FieldPath> embeddedRoot) {
    return false;
  }

  Optional<VectorFieldSpecification> getVectorFieldSpecification(FieldPath path);
}
