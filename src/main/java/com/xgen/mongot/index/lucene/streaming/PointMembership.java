package com.xgen.mongot.index.lucene.streaming;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.lucene.streaming.CandidateFilter.MatchingDocConsumer;
import com.xgen.mongot.index.query.DeadlineExceededException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.PointValues.Relation;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.PointInSetQuery;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.FixedBitSet;
import org.jetbrains.annotations.Nullable;

/**
 * Legacy numeric fields can have only a BKD index. Intersect matching points with one batch of IDs,
 * retaining only batch membership. Broad predicates can be expensive to revisit on each refill.
 */
final class PointMembership {
  // One KiB per batch, independent of segment size. Collisions take the exact lookup below.
  private static final int BUCKETS = 8192;
  private static final int SET_RESERVATION_BATCH = 256;

  @FunctionalInterface
  private interface Predicate {
    Relation compare(byte[] min, byte[] max);
  }

  record Selection(PointValues points, Predicate predicate) {
    Relation coverage(int maxDoc) throws IOException {
      Relation bounds =
          this.predicate.compare(this.points.getMinPackedValue(), this.points.getMaxPackedValue());
      return bounds == Relation.CELL_INSIDE_QUERY && this.points.getDocCount() < maxDoc
          ? Relation.CELL_CROSSES_QUERY
          : bounds;
    }

    void visitMatches(QueryTimeout timeout, MatchingDocConsumer consumer) throws IOException {
      intersect(this.points, this.predicate, timeout, consumer);
    }
  }

  static CandidateFilter compile(
      LeafReader leaf, PointRangeQuery range, @Nullable QueryTimeout timeout) throws IOException {
    return compile(leaf, range, timeout, null);
  }

  static CandidateFilter compile(
      LeafReader leaf,
      PointRangeQuery range,
      @Nullable QueryTimeout timeout,
      @Nullable DeepStreamMemory countMemory)
      throws IOException {
    return forSelection(leaf, selectRange(leaf, range), timeout, countMemory);
  }

  static CandidateFilter compile(
      LeafReader leaf,
      PointInSetQuery set,
      @Nullable QueryTimeout timeout,
      @Nullable DeepStreamMemory memory,
      boolean cache)
      throws IOException {
    var selection = selectSet(leaf, set, timeout, memory);
    return forSelection(leaf, selection, timeout, cache ? memory : null);
  }

  static @Nullable Selection select(
      LeafReader leaf, Query query, QueryTimeout timeout, DeepStreamMemory memory)
      throws IOException {
    return switch (query) {
      case PointRangeQuery range -> selectRange(leaf, range);
      case PointInSetQuery set -> selectSet(leaf, set, timeout, memory);
      default -> throw new IllegalArgumentException("Expected a point filter");
    };
  }

  private static @Nullable Selection selectRange(LeafReader leaf, PointRangeQuery range)
      throws IOException {
    var points = leaf.getPointValues(range.getField());
    if (points == null) {
      return null;
    }
    validateDimensions(points, range.getNumDims(), range.getBytesPerDim(), range.getField());
    byte[] lower = range.getLowerPoint();
    byte[] upper = range.getUpperPoint();
    return new Selection(points, (min, max) -> compare(lower, upper, min, max));
  }

  private static @Nullable Selection selectSet(
      LeafReader leaf,
      PointInSetQuery set,
      @Nullable QueryTimeout timeout,
      @Nullable DeepStreamMemory memory)
      throws IOException {
    var points = leaf.getPointValues(set.getField());
    if (points == null) {
      return null;
    }
    validateDimensions(points, set.getNumDims(), set.getBytesPerDim(), set.getField());
    var lower = points.getMinPackedValue();
    var upper = points.getMaxPackedValue();
    var packed = set.getPackedPoints();
    var requested = packed.iterator();
    // Prove disjoint and uniform segments before reserving a copy of the query values.
    @Var int termsRead = 0;
    @Var byte[] firstMatch = null;
    while (requested.hasNext()) {
      checkTime(timeout, termsRead++);
      var value = requested.next();
      if (Arrays.compareUnsigned(value, lower) >= 0) {
        firstMatch = value;
        break;
      }
    }
    if (firstMatch == null || Arrays.compareUnsigned(firstMatch, upper) > 0) {
      return null;
    }
    if (Arrays.equals(lower, upper)) {
      return new Selection(points, (min, max) -> Relation.CELL_INSIDE_QUERY);
    }

    long bytesPerValue = 40L + set.getBytesPerDim();
    if (memory != null) {
      memory.reserve(64L + bytesPerValue);
    }
    var values = new ArrayList<byte[]>();
    values.add(firstMatch);
    @Var int uncharged = 0;
    // The packed values are sorted. Nothing past the segment maximum can match.
    while (requested.hasNext()) {
      checkTime(timeout, termsRead++);
      var value = requested.next();
      if (Arrays.compareUnsigned(value, upper) > 0) {
        break;
      }
      if (memory != null) {
        uncharged++;
        if (uncharged == SET_RESERVATION_BATCH) {
          memory.reserve(bytesPerValue * uncharged);
          uncharged = 0;
        }
      }
      values.add(value);
    }
    if (memory != null && uncharged != 0) {
      memory.reserve(bytesPerValue * uncharged);
    }
    Predicate predicate =
        (min, max) -> {
          int index = Collections.binarySearch(values, min, Arrays::compareUnsigned);
          if (index >= 0 && Arrays.equals(min, max)) {
            return Relation.CELL_INSIDE_QUERY;
          }
          int first = index >= 0 ? index : -index - 1;
          return first < values.size() && Arrays.compareUnsigned(values.get(first), max) <= 0
              ? Relation.CELL_CROSSES_QUERY
              : Relation.CELL_OUTSIDE_QUERY;
        };
    return new Selection(points, predicate);
  }

  private static void checkTime(@Nullable QueryTimeout timeout, int visited) {
    if ((visited & 255) == 0 && timeout != null && timeout.shouldExit()) {
      throw new DeadlineExceededException();
    }
  }

  private static void validateDimensions(PointValues points, int dims, int bytes, String field)
      throws IOException {
    if (dims != 1
        || points.getNumIndexDimensions() != 1
        || bytes != points.getBytesPerDimension()) {
      throw new IllegalArgumentException("Unsupported streaming point query on " + field);
    }
  }

  private static CandidateFilter forSelection(
      LeafReader leaf,
      @Nullable Selection selection,
      @Nullable QueryTimeout timeout,
      @Nullable DeepStreamMemory countMemory)
      throws IOException {
    if (selection == null) {
      return CandidateFilter.NONE;
    }
    var coverage = selection.coverage(leaf.maxDoc());
    if (coverage == Relation.CELL_OUTSIDE_QUERY) {
      return CandidateFilter.NONE;
    }
    if (coverage == Relation.CELL_INSIDE_QUERY) {
      return CandidateFilter.ALL;
    }
    var batch = batchMembership(selection.points(), selection.predicate(), timeout);
    if (countMemory == null) {
      return batch;
    }
    // Count batches run serially. Allocate an optional leaf bitmap only after all mandatory
    // filter clauses have reserved memory, so a cache cannot prevent the query from running.
    return new CandidateFilter() {
      private @Nullable CandidateFilter selected;
      private boolean testedFirstBatch;

      @Override
      public void test(int[] docs, boolean[] matches) throws IOException {
        cached().test(docs, matches);
      }

      @Override
      public void test(int[] docs, boolean[] matches, int maxMatches) throws IOException {
        // A threshold that fits in this batch may avoid building the bitmap.
        if (this.selected == null && !this.testedFirstBatch) {
          this.testedFirstBatch = true;
          batch.test(docs, matches, maxMatches);
          return;
        }
        cached().test(docs, matches, maxMatches);
      }

      private CandidateFilter cached() throws IOException {
        if (this.selected == null) {
          this.selected =
              countMemory.tryReserve(
                      64L + Long.BYTES * (long) FixedBitSet.bits2words(leaf.maxDoc()))
                  ? bitmapMembership(
                      selection.points(), selection.predicate(), timeout, leaf.maxDoc())
                  : batch;
        }
        return this.selected;
      }
    };
  }

  private static CandidateFilter bitmapMembership(
      PointValues points, Predicate predicate, @Nullable QueryTimeout timeout, int maxDoc)
      throws IOException {
    var members = new FixedBitSet(maxDoc);
    intersect(points, predicate, timeout, members::set);
    return (docs, matches) -> {
      for (int i = 0; i < docs.length; i++) {
        matches[i] = members.get(docs[i]);
      }
    };
  }

  private static CandidateFilter batchMembership(
      PointValues points, Predicate predicate, @Nullable QueryTimeout timeout) {
    return new CandidateFilter() {
      @Override
      public void test(int[] docs, boolean[] matches) throws IOException {
        test(docs, matches, docs.length);
      }

      @Override
      public void test(int[] docs, boolean[] matches, int maxMatches) throws IOException {
        Arrays.fill(matches, false);
        if (docs.length == 0) {
          return;
        }
        var candidates = new FixedBitSet(BUCKETS);
        for (int doc : docs) {
          candidates.set(doc & (BUCKETS - 1));
        }
        var batch =
            new MatchingDocConsumer() {
              int remaining = Math.min(docs.length, maxMatches);

              @Override
              public void accept(int doc) {
                if (!candidates.get(doc & (BUCKETS - 1))) {
                  return;
                }
                int pos = Arrays.binarySearch(docs, doc);
                if (pos >= 0 && !matches[pos]) {
                  matches[pos] = true;
                  if (--this.remaining == 0) {
                    throw new CollectionTerminatedException();
                  }
                }
              }
            };
        try {
          intersect(points, predicate, timeout, batch);
        } catch (CollectionTerminatedException enoughMatches) {
          // The caller has enough distinct matches from this batch.
        }
      }
    };
  }

  private static void intersect(
      PointValues points,
      Predicate predicate,
      @Nullable QueryTimeout timeout,
      MatchingDocConsumer accept)
      throws IOException {
    points.intersect(
        new PointValues.IntersectVisitor() {
          int visited;

          private void checkTime() {
            if (timeout != null && timeout.shouldExit()) {
              throw new DeadlineExceededException();
            }
          }

          private void checkVisit() {
            if ((this.visited++ & 255) == 0) {
              checkTime();
            }
          }

          @Override
          public void visit(int doc) throws IOException {
            checkVisit();
            accept.accept(doc);
          }

          @Override
          public void visit(int doc, byte[] value) throws IOException {
            checkVisit();
            if (predicate.compare(value, value) == Relation.CELL_INSIDE_QUERY) {
              accept.accept(doc);
            }
          }

          @Override
          public Relation compare(byte[] min, byte[] max) {
            checkTime();
            return predicate.compare(min, max);
          }
        });
  }

  private static Relation compare(byte[] lower, byte[] upper, byte[] min, byte[] max) {
    if (Arrays.compareUnsigned(min, upper) > 0 || Arrays.compareUnsigned(max, lower) < 0) {
      return Relation.CELL_OUTSIDE_QUERY;
    }
    if (Arrays.compareUnsigned(min, lower) >= 0 && Arrays.compareUnsigned(max, upper) <= 0) {
      return Relation.CELL_INSIDE_QUERY;
    }
    return Relation.CELL_CROSSES_QUERY;
  }

  private PointMembership() {}
}
