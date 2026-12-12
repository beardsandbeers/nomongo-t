package com.xgen.mongot.index.lucene.sort;

import com.google.common.collect.ImmutableSet;
import com.xgen.mongot.index.definition.FieldDefinition;
import com.xgen.mongot.index.definition.IndexSortValidator;
import com.xgen.mongot.index.definition.SearchFieldDefinitionResolver;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.sort.LuceneSortFactory;
import com.xgen.mongot.index.lucene.query.sort.mixed.MqlMixedSort;
import com.xgen.mongot.index.query.sort.MongotSortField;
import com.xgen.mongot.index.query.sort.Sort;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.FieldPath;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.lucene.search.SortField;

/**
 * Factory for creating Lucene {@link org.apache.lucene.search.Sort} objects for index sorting.
 * Assumes sort fields have been pre-validated in {@link
 * com.xgen.mongot.index.definition.IndexSortValidator}
 */
public class LuceneIndexSortFactory {
  private final SearchFieldDefinitionResolver fieldDefinitionResolver;

  public LuceneIndexSortFactory(SearchFieldDefinitionResolver fieldDefinitionResolver) {
    this.fieldDefinitionResolver = fieldDefinitionResolver;
  }

  /**
   * Create a Lucene Sort from a validated Sort spec.
   *
   * @param sort the sort specification
   * @return Lucene Sort object
   */
  public org.apache.lucene.search.Sort createIndexSort(Sort sort) {
    List<SortField> sortFields = new ArrayList<>();

    for (MongotSortField mongotSortField : sort.getSortFields()) {
      sortFields.addAll(createSortFieldsFromMongotField(sort, mongotSortField));
    }

    return new org.apache.lucene.search.Sort(sortFields.toArray(new SortField[0]));
  }

  /** Build one key, including any physical presence prefix. */
  public List<SortField> createSortFieldsFromMongotField(
      Sort sort, MongotSortField mongotSortField) {
    var path = mongotSortField.field();
    FieldDefinition fieldDefinition =
        Check.isPresent(
            sort.indexSortSourcePaths().containsKey(path.toString())
                ? Optional.ofNullable(
                    this.fieldDefinitionResolver.indexDefinition.getIndexSortFields().get(path))
                : this.fieldDefinitionResolver.getFieldDefinition(path, Optional.empty()),
            "fieldDefinition");

    var capabilities = this.fieldDefinitionResolver.getIndexCapabilities();
    var column = IndexSortValidator.nativeSortColumn(path, fieldDefinition, capabilities);
    if (column.isEmpty()) {
      // MqlMixedSort handles null/missing internally, so it needs no nullness prefix.
      return List.of(new MqlMixedSort(mongotSortField, Optional.empty()));
    }

    var type = column.get();
    var sortField =
        LuceneSortFactory.createIndexSortField(
                mongotSortField,
                ImmutableSet.of(type),
                Optional.empty(),
                Optional.empty(),
                capabilities,
                true)
            .orElseThrow(() -> new IllegalStateException("Failed to create sort field " + path));

    if (type == FieldName.TypeField.NUMBER_INT64_V2 || type == FieldName.TypeField.DATE_V2) {
      FieldPath nullnessPath = FieldPath.newRoot(FieldName.getNullnessFieldName(path));
      MongotSortField nullnessSortField =
          new MongotSortField(nullnessPath, mongotSortField.options());
      return List.of(LuceneSortFactory.createNullnessSortField(nullnessSortField), sortField);
    }
    return List.of(sortField);
  }
}
