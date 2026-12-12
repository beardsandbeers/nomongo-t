package com.xgen.mongot.index.query.sort;

import org.apache.lucene.search.SortField;

/** Properties of a query sort component that survive wrapping and local comparator selection. */
public interface SortKeyMetadata {
  default boolean isNullness() {
    return false;
  }

  default boolean usesExactNumericOrder() {
    return false;
  }

  static boolean isNullness(SortField field) {
    return field instanceof SortKeyMetadata key && key.isNullness();
  }

  static boolean usesExactNumericOrder(SortField field) {
    return field instanceof SortKeyMetadata key && key.usesExactNumericOrder();
  }
}
