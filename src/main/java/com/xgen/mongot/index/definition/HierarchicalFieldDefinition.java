package com.xgen.mongot.index.definition;

import java.util.Map;
import java.util.Optional;

public interface HierarchicalFieldDefinition {
  Optional<FieldDefinition> getField(String fieldName);

  Map<String, FieldDefinition> fields();

  /** Preserve registration when a serialized mapping is parsed again. */
  default Map<String, FieldDefinition> fieldsForBson() {
    return fieldHierarchyContext().fieldsForBson(fields());
  }

  DynamicDefinition dynamic();

  FieldHierarchyContext fieldHierarchyContext();
}
