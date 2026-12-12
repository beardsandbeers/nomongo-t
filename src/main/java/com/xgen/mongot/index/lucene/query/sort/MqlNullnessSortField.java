package com.xgen.mongot.index.lucene.query.sort;

import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.sort.comparator.BsonConverter;
import com.xgen.mongot.index.lucene.query.sort.comparator.FieldComparatorBsonWrapper;
import com.xgen.mongot.index.lucene.query.sort.comparator.MqlLongComparator;
import com.xgen.mongot.index.lucene.searcher.FieldToSortableTypesMapping;
import com.xgen.mongot.index.query.sort.MongotSortField;
import com.xgen.mongot.index.query.sort.NullEmptySortPosition;
import com.xgen.mongot.index.query.sort.SortKeyMetadata;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.util.FieldPath;
import java.io.IOException;
import java.util.Optional;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.FieldComparator;
import org.apache.lucene.search.LeafFieldComparator;
import org.apache.lucene.search.Pruning;
import org.bson.BsonInt64;
import org.bson.BsonValue;
import org.jetbrains.annotations.Nullable;

/**
 * A {@link MqlSortedNumericSortField} for {@code $meta/nullness} fields that wraps its comparator
 * in {@link FieldComparatorBsonWrapper}, so {@code FieldDoc.fields[]} produces {@link BsonInt64}
 * (or {@code BsonMinKey}/{@code BsonMaxKey} for missing values) instead of raw {@code Long}.
 *
 * <p>This keeps nullness sort fields consistent with other MQL sort types (e.g. {@link
 * MqlLongSort}, {@link MqlDateSort}), eliminating the need for post-hoc Long-to-BsonValue coercion
 * in {@code SequenceToken} and {@code AbstractLuceneSearchManager}.
 *
 * <p>The writer records whether the field has a numeric/date value. For a query selecting null from
 * an array, that physical marker needs correcting to match the selected value.
 */
public class MqlNullnessSortField extends MqlSortedNumericSortField implements SortKeyMetadata {

  private static final BsonConverter<Long> LONG_CONVERTER =
      new BsonConverter<>(null) {
        @Override
        public Long decodeNonMissingValue(BsonValue value) {
          return value.asInt64().longValue();
        }

        @Override
        public BsonValue encodeNonMissingValue(Long value) {
          return new BsonInt64(value);
        }
      };

  private final NullEmptySortPosition nullEmptySortPosition;
  private final Optional<String> winningNullColumn;

  MqlNullnessSortField(MongotSortField mongotSortField) {
    this(mongotSortField, checkedOptions(mongotSortField), Optional.empty());
  }

  static MqlNullnessSortField forQuery(
      MongotSortField marker, FieldPath valuePath, FieldToSortableTypesMapping mapping) {
    var options = checkedOptions(marker);
    var nullColumn = FieldName.TypeField.NULL;
    return new MqlNullnessSortField(
        marker,
        options,
        options.selectsNullOverValue()
                && mapping.rootFieldsToSortableTypes().containsEntry(valuePath, nullColumn)
            ? Optional.of(nullColumn.getLuceneFieldName(valuePath, Optional.empty()))
            : Optional.empty());
  }

  private MqlNullnessSortField(
      MongotSortField mongotSortField,
      UserFieldSortOptions options,
      Optional<String> winningNullColumn) {
    super(
        // Callers pre-wrap the field path with FieldName.getNullnessFieldName(), so
        // field().toString() is already the full "$meta/nullness/<path>" Lucene field name.
        mongotSortField.field().toString(),
        Type.LONG,
        mongotSortField.options().isReverse(),
        options.selector().numericSelector,
        winningNullColumn.isEmpty(),
        // isIndexWriterConfigSortField is always false: nothing ever calls getComparator() on the
        // index sort's own nullness field. IndexSortSortedNumericDocValuesRangeQuery only calls
        // getComparator() on the primary sort field after its field name matches the query field,
        // and the primary is a typed column.
        false);
    this.nullEmptySortPosition = options.nullEmptySortPosition();
    this.winningNullColumn = winningNullColumn;
    // The $nullness field has value 0 for documents that have the sort field value. Documents
    // missing the sort field also miss the $nullness field, so Lucene uses this configured
    // missing value to place them at the correct end of the sort order.
    setMissingValue(this.nullEmptySortPosition.getNullnessMissingValue());
  }

  private static UserFieldSortOptions checkedOptions(MongotSortField mongotSortField) {
    if (!(mongotSortField.options() instanceof UserFieldSortOptions userOpts)) {
      throw new IllegalArgumentException(
          "MqlNullnessSortField requires UserFieldSortOptions, got: "
              + mongotSortField.options().getClass().getSimpleName());
    }
    return userOpts;
  }

  @Override
  public boolean isNullness() {
    return true;
  }

  @Override
  protected final FieldComparator<?> createQueryTimeFieldComparator(
      int numHits, Pruning lucenePruning) {
    return new FieldComparatorBsonWrapper<>(
        new MqlLongComparator(
            numHits,
            getField(),
            getReverse(),
            Pruning.NONE,
            getNumericType(),
            getSelector(),
            this.nullEmptySortPosition) {
          @Override
          public LeafFieldComparator getLeafComparator(LeafReaderContext context)
              throws IOException {
            if (winningNullColumn.isEmpty()) {
              return super.getLeafComparator(context);
            }
            var nulls = context.reader().getSortedDocValues(winningNullColumn.get());
            if (nulls == null) {
              return super.getLeafComparator(context);
            }
            return new LongLeafComparator(context) {
              @Override
              public @Nullable Long getValueForDoc(int doc) throws IOException {
                return nulls.advanceExact(doc) ? null : super.getValueForDoc(doc);
              }
            };
          }
        },
        LONG_CONVERTER,
        this.nullEmptySortPosition.getNullMissingSortValue());
  }
}
