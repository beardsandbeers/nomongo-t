package com.xgen.mongot.index.lucene.query.sort.comparator;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.join.BitSetProducer;
import org.jetbrains.annotations.Nullable;

/** Structural parent boundaries and a leaf-local selector for children inside a candidate block. */
public record ScopeFilters(
    BitSetProducer parents, ChildSource source, @Nullable BucketReductions reductions) {
  public ScopeFilters(BitSetProducer parents, ChildSource source) {
    this(parents, source, null);
  }

  /** Each type has its own forward-only child scorer and last-parent reduction. */
  public static final class BucketReductions {
    private final Map<String, BlockJoinReducedNumericDocValues> numbers = new HashMap<>();
    private final Map<String, BlockJoinReducedSortedDocValues> ordinals = new HashMap<>();

    private void reset() {
      this.numbers.values().forEach(BlockJoinReducedNumericDocValues::release);
      this.ordinals.values().forEach(BlockJoinReducedSortedDocValues::release);
      this.numbers.clear();
      this.ordinals.clear();
    }
  }

  public ScopeFilters forBuckets(Consumer<Runnable> onLeafChange) {
    if (this.source instanceof IndexedChildren) {
      return this;
    }
    var cache = new BucketReductions();
    onLeafChange.accept(cache::reset);
    return new ScopeFilters(this.parents, this.source, cache);
  }

  public NumericDocValues reduceNumeric(
      String field, NumericDocValues child, LeafReaderContext leaf, boolean max)
      throws IOException {
    if (this.reductions != null) {
      var existing = this.reductions.numbers.get(field);
      if (existing != null) {
        return existing;
      }
    }
    var reduced =
        new BlockJoinReducedNumericDocValues(
            child, this.parents.getBitSet(leaf), this.source.open(leaf), max);
    if (this.reductions != null) {
      this.reductions.numbers.put(field, reduced);
    }
    return reduced;
  }

  public SortedDocValues reduceOrdinals(
      String field, SortedDocValues child, LeafReaderContext leaf, boolean max) throws IOException {
    if (this.reductions != null) {
      var existing = this.reductions.ordinals.get(field);
      if (existing != null) {
        return existing;
      }
    }
    var reduced =
        new BlockJoinReducedSortedDocValues(
            child, this.parents.getBitSet(leaf), this.source.open(leaf), max);
    if (this.reductions != null) {
      this.reductions.ordinals.put(field, reduced);
    }
    return reduced;
  }

  public interface Children {
    int next(int start, int end) throws IOException;
  }

  public sealed interface ChildSource permits IndexedChildren, ConfirmedChildren {
    @Nullable
    Children open(LeafReaderContext leaf) throws IOException;
  }

  public ScopeFilters(BitSetProducer parents, BitSetProducer children) {
    this(parents, new IndexedChildren(children));
  }

  private record IndexedChildren(BitSetProducer bits) implements ChildSource {
    @Override
    public @Nullable Children open(LeafReaderContext leaf) throws IOException {
      var matches = this.bits.getBitSet(leaf);
      return matches == null ? null : (start, end) -> matches.nextSetBit(start);
    }
  }

  /** Delay expensive or fallible confirmations until the collector requests their parent. */
  public static ScopeFilters withinBlocks(BitSetProducer parents, Weight weight) {
    return new ScopeFilters(parents, new ConfirmedChildren(weight));
  }

  private record ConfirmedChildren(Weight weight) implements ChildSource {
    @Override
    public @Nullable Children open(LeafReaderContext leaf) throws IOException {
      var scorer = this.weight.scorer(leaf);
      if (scorer == null) {
        return null;
      }
      var confirmation = scorer.twoPhaseIterator();
      var approximation = confirmation == null ? scorer.iterator() : confirmation.approximation();
      var live = leaf.reader().getLiveDocs();
      return (start, end) -> {
        if (start >= end) {
          return DocIdSetIterator.NO_MORE_DOCS;
        }
        int first =
            approximation.docID() < start ? approximation.advance(start) : approximation.docID();
        for (int id = first; id < end; id = approximation.nextDoc()) {
          if ((live == null || live.get(id)) && (confirmation == null || confirmation.matches())) {
            return id;
          }
        }
        return DocIdSetIterator.NO_MORE_DOCS;
      };
    }
  }

  /**
   * Fails loudly if a scoped sort is about to run with pruning enabled. The block-join reduced
   * doc-values a scoped sort injects ({@link BlockJoinReducedNumericDocValues}, {@link
   * BlockJoinReducedSortedDocValues}) support {@code advanceExact} only; pruning would drive them
   * as a competitive iterator via {@code nextDoc}/{@code advance}, which they cannot serve. The
   * scoped engines always disable pruning, so this only trips if that invariant is ever broken by a
   * future change -- and then it trips early and clearly rather than as a bare {@code
   * UnsupportedOperationException} deep inside collection. See CLOUDP-441845.
   */
  public static void requirePruningDisabled(Pruning pruning) {
    if (pruning != Pruning.NONE) {
      throw new IllegalStateException(
          "embeddedDoc-scoped sort requires pruning disabled: its block-join reduced doc-values "
              + "support advanceExact only, but pruning ("
              + pruning
              + ") drives them as a competitive iterator");
    }
  }
}
