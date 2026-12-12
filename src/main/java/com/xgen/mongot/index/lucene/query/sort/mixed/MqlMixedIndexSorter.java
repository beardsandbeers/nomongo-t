package com.xgen.mongot.index.lucene.query.sort.mixed;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.stream.IntStream;
import org.apache.lucene.index.IndexSorter;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.IntroSorter;
import org.apache.lucene.util.PriorityQueue;
import org.apache.lucene.util.packed.PackedInts;
import org.apache.lucene.util.packed.PackedLongValues;
import org.bson.BsonValue;

/**
 * Index sorting needs a transitive ordering, including when a long is adjacent to a double above
 * 2^53. The query comparator independently chooses its generation's numeric comparison policy.
 */
class MqlMixedIndexSorter implements IndexSorter {
  private final MqlMixedSort parent;
  private final UserFieldSortOptions options;
  private final int direction;

  MqlMixedIndexSorter(MqlMixedSort parent, UserFieldSortOptions options) {
    this.parent = parent;
    this.options = options;
    this.direction = parent.getReverse() ? -1 : 1;
  }

  @Override
  public DocComparator getDocComparator(LeafReader reader, int maxDoc) throws IOException {
    return new LeafKeys(reader, maxDoc);
  }

  /**
   * Flush-time buffered columns only support nextDoc. Store a column ID and a local key per doc. In
   * particular, storing the ordinal keeps memory independent of token lengths. Column zero
   * represents missing and only participates in comparisons after selection.
   */
  private final class LeafKeys implements DocComparator {
    private final MixedLeafFieldComparator[] columns;
    private final byte[] selected;
    private final long[] keys;

    LeafKeys(LeafReader reader, int maxDoc) throws IOException {
      var factories = MqlMixedIndexSorter.this.parent.createMixedFieldComparators();
      var options = MqlMixedIndexSorter.this.options;
      var comparator = CompositeComparator.create(factories, options, 1, true);
      this.columns = new MixedLeafFieldComparator[factories.length + 1];
      this.columns[0] = new MixedEmptyLeafComparator(options.nullEmptySortPosition());
      this.selected = new byte[maxDoc];
      this.keys = new long[maxDoc];

      for (int i = 0; i < factories.length; ++i) {
        var factory = factories[i];
        int priority =
            SortUtil.getBracketPriority(factory.getBsonType(), options.nullEmptySortPosition());
        var leaf = factory.getLeaf(comparator, reader.getContext(), priority);
        if (leaf.isEmpty()) {
          continue;
        }
        byte column = (byte) (i + 1);
        var iterator = leaf.get();
        this.columns[column] = iterator;
        for (int doc = iterator.nextDoc();
            doc != DocIdSetIterator.NO_MORE_DOCS;
            doc = iterator.nextDoc()) {
          long candidate = iterator.indexKey();
          if (this.selected[doc] == 0
              || comparator.selectMultiplier
                      * compare(column, candidate, this.selected[doc], this.keys[doc])
                  < 0) {
            this.selected[doc] = column;
            this.keys[doc] = candidate;
          }
        }
      }
    }

    private int compare(byte a, long left, byte b, long right) {
      if (a == b) {
        return Long.compare(left, right);
      }
      var first = this.columns[a];
      var second = this.columns[b];
      if (first instanceof MixedNumericLeafComparator x
          && second instanceof MixedNumericLeafComparator y) {
        return SortUtil.compareWithinBracketUnsafe(x.decodeKey(left), y.decodeKey(right), true);
      }
      // The remaining columns have distinct brackets except for explicit null and missing.
      return Integer.compare(first.getBracketPriority(), second.getBracketPriority());
    }

    @Override
    public int compare(int a, int b) {
      return MqlMixedIndexSorter.this.direction
          * compare(this.selected[a], this.keys[a], this.selected[b], this.keys[b]);
    }

    BsonValue value(int doc) throws IOException {
      return this.columns[this.selected[doc]].decodeKey(this.keys[doc]);
    }
  }

  /**
   * Lucene reverses each field when merging, so supply natural ranks even for descending sorts.
   * Equal values must share a rank across all segments for later sort keys to break ties.
   */
  @Override
  public ComparableProvider[] getComparableProviders(List<? extends LeafReader> readers)
      throws IOException {
    PriorityQueue<SegmentCursor> queue =
        new PriorityQueue<>(Math.max(1, readers.size())) {
          @Override
          protected boolean lessThan(SegmentCursor a, SegmentCursor b) {
            return compare(a.value, b.value) < 0;
          }
        };
    long total = readers.stream().mapToLong(LeafReader::maxDoc).sum();
    int bits = PackedInts.bitsRequired(total);
    var providers = new ComparableProvider[readers.size()];
    var orderedRanks = new PackedLongValues.Builder[readers.size()];
    for (int i = 0; i < readers.size(); i++) {
      var reader = readers.get(i);
      int count = reader.maxDoc();
      if (count == 0) {
        providers[i] = doc -> 0;
      } else if (isSorted(reader)) {
        var ranks = PackedLongValues.monotonicBuilder(PackedInts.FAST);
        orderedRanks[i] = ranks;
        queue.add(
            new SegmentCursor(
                sequentialKeys(reader),
                IntStream.range(0, count).iterator(),
                (doc, rank) -> ranks.add(rank)));
      } else {
        var leaf = new LeafKeys(reader, count);
        var ranks = PackedInts.getMutable(count, bits, PackedInts.FAST);
        providers[i] = ranks::get;
        queue.add(new SegmentCursor(leaf::value, sortedDocs(leaf, count), ranks::set));
      }
    }

    @Var long rank = this.direction < 0 ? total : 0;
    @Var BsonValue previous = null;
    while (queue.size() > 0) {
      var cursor = queue.top();
      if (previous != null && compare(previous, cursor.value) != 0) {
        rank += this.direction;
      }
      previous = cursor.value;
      cursor.ranks.set(cursor.docId, rank);
      if (cursor.advance()) {
        queue.updateTop();
      } else {
        queue.pop();
      }
    }
    for (int i = 0; i < orderedRanks.length; ++i) {
      if (orderedRanks[i] != null) {
        providers[i] = orderedRanks[i].build()::get;
      }
    }
    return providers;
  }

  private int compare(BsonValue a, BsonValue b) {
    return this.direction
        * SortUtil.mqlMixedCompare(a, b, this.options.nullEmptySortPosition(), true);
  }

  @FunctionalInterface
  private interface KeyReader {
    BsonValue value(int doc) throws IOException;
  }

  @FunctionalInterface
  private interface RankWriter {
    void set(int doc, long rank);
  }

  private KeyReader sequentialKeys(LeafReader reader) throws IOException {
    var comparator =
        CompositeComparator.create(
            this.parent.createMixedFieldComparators(), this.options, 1, true);
    var leaf = comparator.getLeafComparator(reader.getContext());
    // MultiSorter projects each child docID to its enclosing parent. Repeat the parent key
    // here so missing child values do not force an otherwise ordered leaf to materialize.
    String parent = reader.getFieldInfos().getParentField();
    if (reader.getMetaData().hasBlocks() && parent != null) {
      var parents = reader.getNumericDocValues(parent);
      return doc -> {
        if (parents.docID() < doc) {
          leaf.copy(0, parents.advance(doc));
        }
        return comparator.value(0);
      };
    }
    return doc -> {
      leaf.copy(0, doc);
      return comparator.value(0);
    };
  }

  private boolean isSorted(LeafReader reader) throws IOException {
    var keys = sequentialKeys(reader);
    @Var BsonValue previous = keys.value(0);
    for (int doc = 1; doc < reader.maxDoc(); ++doc) {
      BsonValue value = keys.value(doc);
      if (compare(previous, value) > 0) {
        return false;
      }
      previous = value;
    }
    return true;
  }

  /**
   * A segment is ordered by the full tuple of root keys. A secondary column can decrease when the
   * leading key changes. Historical leaves can also be misordered. Stream a column in docID order
   * only if its selected values actually follow that order.
   */
  private static final class SegmentCursor {
    private final RankWriter ranks;
    private final KeyReader keys;
    private final PrimitiveIterator.OfInt docs;
    private int docId;
    private BsonValue value;

    SegmentCursor(KeyReader keys, PrimitiveIterator.OfInt docs, RankWriter ranks)
        throws IOException {
      this.ranks = ranks;
      this.keys = keys;
      this.docs = docs;
      advance();
    }

    boolean advance() throws IOException {
      if (!this.docs.hasNext()) {
        return false;
      }
      this.docId = this.docs.nextInt();
      this.value = this.keys.value(this.docId);
      return true;
    }
  }

  private static PrimitiveIterator.OfInt sortedDocs(DocComparator keys, int maxDoc) {
    int[] order = IntStream.range(0, maxDoc).toArray();
    new IntroSorter() {
      private int pivot;

      @Override
      protected void swap(int i, int j) {
        int id = order[i];
        order[i] = order[j];
        order[j] = id;
      }

      @Override
      protected void setPivot(int i) {
        this.pivot = order[i];
      }

      @Override
      protected int comparePivot(int j) {
        return keys.compare(this.pivot, order[j]);
      }
    }.sort(0, maxDoc);
    return Arrays.stream(order).iterator();
  }

  /** Keep the existing on-disk descriptor. It cannot certify the order of historical leaves. */
  @Override
  public String getProviderName() {
    return "SortField";
  }
}
