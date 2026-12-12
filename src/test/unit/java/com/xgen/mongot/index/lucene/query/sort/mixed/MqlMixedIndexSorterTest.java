package com.xgen.mongot.index.lucene.query.sort.mixed;

import static com.google.common.truth.Truth.assertThat;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.lucene.field.FieldName.TypeField;
import com.xgen.mongot.index.lucene.field.FieldValue;
import com.xgen.mongot.index.lucene.util.LuceneDoubleConversionUtils;
import com.xgen.mongot.index.query.sort.MongotSortField;
import com.xgen.mongot.index.query.sort.NullEmptySortPosition;
import com.xgen.mongot.index.query.sort.SortOrder;
import com.xgen.mongot.index.query.sort.SortSelector;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.util.FieldPath;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopFieldCollectorManager;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.bson.types.ObjectId;
import org.junit.Test;

/** Checks physical docIDs independently of the query comparator's ability to repair the order. */
public class MqlMixedIndexSorterTest {
  private static final FieldPath KEY = FieldPath.newRoot("k");
  private static final UserFieldSortOptions ASC = UserFieldSortOptions.DEFAULT_ASC;
  private static final UserFieldSortOptions DESC = UserFieldSortOptions.DEFAULT_DESC;
  private static final UserFieldSortOptions MISSING_LAST =
      new UserFieldSortOptions(SortOrder.ASC, NullEmptySortPosition.HIGHEST);

  private enum Layout {
    MIXED,
    MIXED_THEN_NATIVE,
    NATIVE_THEN_MIXED,
    BLOCKS;

    private Sort sort(SortField mixed) {
      var nativeSort = new SortedNumericSortField("n", SortField.Type.LONG);
      return switch (this) {
        case MIXED, BLOCKS -> new Sort(mixed);
        case MIXED_THEN_NATIVE -> new Sort(mixed, nativeSort);
        case NATIVE_THEN_MIXED -> new Sort(nativeSort, mixed);
      };
    }
  }

  @Test
  public void sort_minAcrossNumericColumns_selectsSmallerValueFromEitherColumn()
      throws IOException {
    assertOrder(
        ASC,
        Layout.MIXED,
        List.of(row(1, integer(-10), decimal(100)), row(2, integer(1))),
        List.of(row(3, integer(10), decimal(-5)), row(4, decimal(0))),
        List.of(1, 3, 4, 2));
  }

  @Test
  public void sort_maxAcrossNumericColumns_selectsLargerValueFromEitherColumn() throws IOException {
    assertOrder(
        DESC,
        Layout.MIXED,
        List.of(row(1, integer(-10), decimal(100)), row(2, integer(1))),
        List.of(row(3, integer(10), decimal(-5)), row(4, decimal(0))),
        List.of(1, 3, 2, 4));
  }

  @Test
  public void sort_missingPrimary_usesSecondaryAcrossLeaves() throws IOException {
    assertOrder(
        ASC,
        Layout.MIXED_THEN_NATIVE,
        List.of(row(100), row(200)),
        List.of(row(1), row(2)),
        List.of(1, 2, 100, 200));
  }

  @Test
  public void sort_nonMonotonicSecondary_restartsOrderForEachPrimary() throws IOException {
    assertOrder(
        ASC,
        Layout.NATIVE_THEN_MIXED,
        List.of(withNative(1, 0, integer(1)), withNative(2, 1, integer(10))),
        List.of(withNative(3, 0, integer(100)), withNative(4, 1, integer(0))),
        List.of(1, 3, 4, 2));
  }

  @Test
  public void sort_descending_appliesDirectionOnce() throws IOException {
    assertOrder(
        DESC,
        Layout.MIXED,
        List.of(row(100, integer(100)), row(200, integer(200))),
        List.of(row(10, integer(10)), row(20, integer(20))),
        List.of(200, 100, 20, 10));
  }

  @Test
  public void sort_ascending_preservesOrder() throws IOException {
    assertOrder(
        ASC,
        Layout.MIXED,
        List.of(row(100, integer(100)), row(200, integer(200))),
        List.of(row(10, integer(10)), row(20, integer(20))),
        List.of(10, 20, 100, 200));
  }

  @Test
  public void sort_childrenMissingKey_preservesBlockAndOrdersByParent() throws IOException {
    assertOrder(
        MISSING_LAST,
        Layout.BLOCKS,
        List.of(row(100, integer(100)), row(200, integer(200))),
        List.of(row(10, integer(10)), row(20, integer(20))),
        List.of(10, 20, 100, 200));
  }

  @Test
  public void sort_numericExtremes_breaksOnlyExactTiesWithNativeField() throws IOException {
    long limit = 1L << 53;
    assertOrder(
        ASC,
        Layout.MIXED_THEN_NATIVE,
        List.of(
            row(1, integer(limit + 1)),
            row(6, integer(limit)),
            row(9, decimal(+0.0)),
            row(3, decimal(Double.NaN)),
            row(10, decimal(Double.POSITIVE_INFINITY))),
        List.of(
            row(2, decimal(limit)),
            row(4, decimal(Double.NEGATIVE_INFINITY)),
            row(8, decimal(-0.0)),
            row(7, integer(0)),
            row(5, integer(Long.MIN_VALUE))),
        List.of(3, 4, 5, 7, 8, 9, 2, 6, 1, 10));
  }

  @Test
  public void sort_legacyQueryBreaksRoundedTieIndependentlyOfExactPhysicalOrder()
      throws IOException {
    long limit = 1L << 53;
    var key = new MongotSortField(KEY, ASC);
    var layout = Layout.MIXED_THEN_NATIVE;
    var physical = layout.sort(new MqlMixedSort(key, Optional.empty()));
    var exact = layout.sort(MqlMixedSort.exactNumeric(key, Optional.empty()));
    var legacy = layout.sort(MqlMixedSort.forQuery(key, Optional.empty()));
    try (var dir = new ByteBuffersDirectory()) {
      try (var writer = new IndexWriter(dir, new IndexWriterConfig().setIndexSort(physical))) {
        write(writer, layout, List.of(row(1, integer(limit + 1)), row(2, decimal(limit))));
        write(writer, layout, List.of(row(3, integer(-1))));
        writer.forceMerge(1);
      }

      try (var reader = DirectoryReader.open(dir)) {
        assertThat(storedIds(reader, layout)).containsExactly(3, 2, 1).inOrder();
        assertPages(reader, exact, List.of(3, 2, 1));
        assertPages(reader, legacy, List.of(3, 1, 2));
      }
    }
  }

  @Test
  public void sort_distinctBracketsAndUnicode_ordersByBsonValue() throws IOException {
    assertOrder(
        ASC,
        Layout.MIXED_THEN_NATIVE,
        List.of(
            row(10, ordinal(TypeField.TOKEN, "x\uD800\uDC00")),
            row(
                1,
                new SortedDocValuesField(
                    name(TypeField.NULL), new BytesRef(FieldValue.NULL_FIELD_VALUE))),
            row(7, ordinal(TypeField.BOOLEAN, FieldValue.BOOLEAN_FALSE_FIELD_VALUE)),
            row(8, new SortedNumericDocValuesField(name(TypeField.DATE_V2), 0))),
        List.of(
            row(2, integer(-1)),
            row(3, ordinal(TypeField.TOKEN, "x\uE000")),
            row(4, ordinal(TypeField.BOOLEAN, FieldValue.BOOLEAN_TRUE_FIELD_VALUE)),
            row(9, new SortedNumericDocValuesField(name(TypeField.DATE_V2), -1)),
            row(5)),
        List.of(1, 5, 2, 3, 10, 7, 4, 9, 8));
  }

  @Test
  public void sort_secondaryOrdinals_comparesActualValuesAcrossLocalDictionaries()
      throws IOException {
    assertOrder(
        ASC,
        Layout.NATIVE_THEN_MIXED,
        List.of(
            withNative(1, 0, ordinal(TypeField.TOKEN, "x\uD800\uDC00")),
            withNative(2, 1, ordinal(TypeField.TOKEN, "")),
            withNative(3, 0, ordinal(TypeField.UUID, "80000000-0000-0000-0000-000000000000")),
            withNative(4, 0, oid("800000000000000000000000"))),
        List.of(
            withNative(5, 0, ordinal(TypeField.TOKEN, "x\uE000")),
            withNative(6, 1, ordinal(TypeField.TOKEN, "x\u0000")),
            withNative(7, 0, ordinal(TypeField.UUID, "7fffffff-ffff-ffff-ffff-ffffffffffff")),
            withNative(8, 0, oid("7fffffffffffffffffffffff"))),
        List.of(5, 1, 7, 3, 8, 4, 2, 6));
  }

  @Test
  public void sort_explicitNullCanWinSelection_tiesWithMissingAcrossLeaves() throws IOException {
    assertOrder(
        ASC,
        Layout.MIXED_THEN_NATIVE,
        List.of(
            row(3, integer(-1)),
            row(
                1,
                integer(10),
                new SortedDocValuesField(
                    name(TypeField.NULL), new BytesRef(FieldValue.NULL_FIELD_VALUE)))),
        List.of(row(4, integer(2)), row(2)),
        List.of(1, 2, 3, 4));
  }

  @Test
  public void sort_appendAndMergeWithMismatchedHistoricalOrder_queriesRemainCorrect()
      throws IOException {
    // The old writer selected double 100 instead of long -10. Recreate that leaf with the
    // same physical descriptor by selecting MAX for an ascending sort.
    var max =
        new UserFieldSortOptions(SortOrder.ASC, SortSelector.MAX, NullEmptySortPosition.LOWEST);
    var historical = new Sort(new MqlMixedSort(new MongotSortField(KEY, max), Optional.empty()));
    var key = new MongotSortField(KEY, ASC);
    var physical = new Sort(new MqlMixedSort(key, Optional.empty()));
    var query = new Sort(MqlMixedSort.forQuery(key, Optional.empty()));
    var expected = List.of(1, 3, 2, 4);
    try (var dir = new ByteBuffersDirectory()) {
      try (var writer = new IndexWriter(dir, new IndexWriterConfig().setIndexSort(historical))) {
        write(
            writer, Layout.MIXED, List.of(row(1, integer(-10), decimal(100)), row(2, integer(1))));
      }
      try (var reopened = DirectoryReader.open(dir)) {
        assertThat(storedIds(reopened, Layout.MIXED)).containsExactly(2, 1).inOrder();
        assertPages(reopened, query, List.of(1, 2));
      }

      try (var writer = new IndexWriter(dir, new IndexWriterConfig().setIndexSort(physical))) {
        write(writer, Layout.MIXED, List.of(row(4, decimal(7)), row(3, integer(0))));
        try (var appended = DirectoryReader.open(writer)) {
          assertThat(appended.leaves()).hasSize(2);
          assertPages(appended, query, expected);
        }
        writer.forceMerge(1);
      }

      try (var merged = DirectoryReader.open(dir)) {
        assertThat(merged.leaves()).hasSize(1);
        // Lucene merges preserve the relative order of documents in the original leaf.
        assertThat(storedIds(merged, Layout.MIXED)).containsAtLeast(2, 1).inOrder();
        assertPages(merged, query, expected);
      }
    }
  }

  private static Field oid(String hex) {
    return new SortedSetDocValuesField(
        name(TypeField.OBJECT_ID), new BytesRef(new ObjectId(hex).toByteArray()));
  }

  private static String name(TypeField field) {
    return field.getLuceneFieldName(KEY, Optional.empty());
  }

  private static Field integer(long value) {
    return new SortedNumericDocValuesField(name(TypeField.NUMBER_INT64_V2), value);
  }

  private static Field decimal(double value) {
    return new SortedNumericDocValuesField(
        name(TypeField.NUMBER_DOUBLE_V2), LuceneDoubleConversionUtils.toMqlSortableLong(value));
  }

  private static Field ordinal(TypeField type, String value) {
    return new SortedSetDocValuesField(name(type), new BytesRef(value));
  }

  private static Document row(int id, Field... keys) {
    return withNative(id, id, keys);
  }

  private static Document withNative(int id, int value, Field... keys) {
    var doc = new Document();
    doc.add(new StoredField("id", id));
    doc.add(new StringField("type", "root", Field.Store.NO));
    doc.add(new SortedNumericDocValuesField("n", value));
    for (var key : keys) {
      doc.add(key);
    }
    return doc;
  }

  private static int id(Document doc) {
    return doc.getField("id").numericValue().intValue();
  }

  private static void write(IndexWriter writer, Layout layout, List<Document> rows)
      throws IOException {
    for (var row : rows) {
      if (layout == Layout.BLOCKS) {
        var child = new Document();
        child.add(new StoredField("child", id(row)));
        writer.addDocuments(List.of(child, row));
      } else {
        writer.addDocument(row);
      }
    }
    writer.commit();
  }

  private static void assertOrder(
      UserFieldSortOptions options,
      Layout layout,
      List<Document> first,
      List<Document> second,
      List<Integer> expected)
      throws IOException {
    var key = new MongotSortField(KEY, options);
    var physical = layout.sort(new MqlMixedSort(key, Optional.empty()));
    var query = layout.sort(MqlMixedSort.exactNumeric(key, Optional.empty()));
    try (var dir = new ByteBuffersDirectory()) {
      try (var writer =
          new IndexWriter(
              dir, new IndexWriterConfig().setIndexSort(physical).setParentField("root"))) {
        write(writer, layout, first);
        write(writer, layout, second);

        try (var flushed = DirectoryReader.open(writer)) {
          assertThat(flushed.leaves()).hasSize(2);
          assertLeaf(flushed.leaves().get(0).reader(), layout, first, expected);
          assertLeaf(flushed.leaves().get(1).reader(), layout, second, expected);
          assertPages(flushed, query, expected);
        }
        writer.forceMerge(1);
        try (var merged = DirectoryReader.open(writer)) {
          assertThat(merged.leaves()).hasSize(1);
          assertThat(storedIds(merged, layout)).containsExactlyElementsIn(expected).inOrder();
          assertPages(merged, query, expected);
        }
      }
      try (var reopened = DirectoryReader.open(dir)) {
        assertThat(storedIds(reopened, layout)).containsExactlyElementsIn(expected).inOrder();
        assertPages(reopened, query, expected);
      }
    }
  }

  private static void assertLeaf(
      IndexReader leaf, Layout layout, List<Document> rows, List<Integer> expected)
      throws IOException {
    var ids = rows.stream().map(MqlMixedIndexSorterTest::id).toList();
    assertThat(storedIds(leaf, layout))
        .containsExactlyElementsIn(expected.stream().filter(ids::contains).toList())
        .inOrder();
  }

  private static List<Integer> storedIds(IndexReader reader, Layout layout) throws IOException {
    var fields = reader.storedFields();
    var ids = new ArrayList<Integer>();
    for (int i = 0; i < reader.maxDoc(); i++) {
      if (layout == Layout.BLOCKS) {
        var child = fields.document(i).getField("child");
        assertThat(child.numericValue().intValue()).isEqualTo(id(fields.document(++i)));
      }
      ids.add(id(fields.document(i)));
    }
    return ids;
  }

  private static void assertPages(IndexReader reader, Sort query, List<Integer> expected)
      throws IOException {
    var searcher = new IndexSearcher(reader);
    var roots = new TermQuery(new Term("type", "root"));
    var stored = searcher.storedFields();
    @Var FieldDoc after = null;
    for (int id : expected) {
      var page = searcher.search(roots, new TopFieldCollectorManager(query, 1, after, 0));
      assertThat(page.scoreDocs).hasLength(1);
      after = (FieldDoc) page.scoreDocs[0];
      assertThat(id(stored.document(after.doc))).isEqualTo(id);
    }
    assertThat(searcher.search(roots, new TopFieldCollectorManager(query, 1, after, 0)).scoreDocs)
        .isEmpty();
  }
}
