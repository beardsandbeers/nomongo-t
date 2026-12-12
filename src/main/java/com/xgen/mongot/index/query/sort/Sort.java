package com.xgen.mongot.index.query.sort;

import static com.google.common.collect.ImmutableList.toImmutableList;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.parser.BsonParseContext;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import java.util.List;
import java.util.Map;
import org.bson.BsonValue;

public record Sort(
    ImmutableList<MongotSortField> fields, Map<String, List<List<String>>> indexSortSourcePaths)
    implements SortSpec {
  public Sort(ImmutableList<MongotSortField> fields) {
    this(fields, Map.of());
  }

  public Sort(
      ImmutableList<MongotSortField> fields, Map<String, List<List<String>>> indexSortSourcePaths) {
    this.fields = fields;
    // Index-only metadata is copied with the sort and encoded separately from the query syntax.
    this.indexSortSourcePaths =
        indexSortSourcePaths.isEmpty()
            ? Map.of()
            : indexSortSourcePaths.entrySet().stream()
                .collect(
                    ImmutableMap.toImmutableMap(
                        Map.Entry::getKey,
                        entry -> entry.getValue().stream().map(List::copyOf).toList()));
  }

  /** Inverse of Lucene's default sort order. */
  public static final SortSpec REVERSE_RELEVANCE =
      new Sort(
          ImmutableList.of(
              new MongotSortField(
                  FieldPath.newRoot("score"),
                  new MetaSortOptions(SortOrder.ASC, MetaSortField.SEARCH_SCORE))));

  @Override
  public Sort invert() {
    var invertedSortFields =
        this.fields.stream().map(MongotSortField::invert).collect(toImmutableList());
    return new Sort(invertedSortFields);
  }

  @Override
  public ImmutableList<MongotSortField> getSortFields() {
    return this.fields;
  }

  public static SortSpec fromBson(BsonParseContext context, BsonValue value)
      throws BsonParseException {
    return fromBsonAsSort(context, value);
  }

  public static Sort fromBsonAsSort(BsonParseContext context, BsonValue value)
      throws BsonParseException {
    var fields = SortSpec.getSortFieldsFromBson(context, value);
    return new Sort(fields);
  }
}
