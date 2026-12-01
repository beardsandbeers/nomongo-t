package com.xgen.mongot.index.lucene.streaming;

import com.xgen.mongot.index.query.DeadlineExceededException;
import java.io.IOException;
import java.util.Arrays;
import java.util.function.IntConsumer;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.PointValues.Relation;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.util.FixedBitSet;
import org.jetbrains.annotations.Nullable;

/**
 * Legacy numeric fields can have only a BKD index. Intersect matching points with one batch of IDs,
 * retaining only batch membership. A broad range can be expensive to revisit on each refill.
 */
final class PointRangeMembership {
  // One KiB per batch, independent of segment size. Collisions take the exact lookup below.
  private static final int BUCKETS = 8192;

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
    var points = leaf.getPointValues(range.getField());
    if (points == null) {
      return CandidateFilter.NONE;
    }
    if (range.getNumDims() != 1
        || points.getNumIndexDimensions() != 1
        || range.getBytesPerDim() != points.getBytesPerDimension()) {
      throw new IllegalArgumentException(
          "Unsupported streaming point range on " + range.getField());
    }
    byte[] lower = range.getLowerPoint();
    byte[] upper = range.getUpperPoint();
    Relation bounds = compare(lower, upper, points.getMinPackedValue(), points.getMaxPackedValue());
    if (bounds == Relation.CELL_OUTSIDE_QUERY) {
      return CandidateFilter.NONE;
    }
    if (bounds == Relation.CELL_INSIDE_QUERY && points.getDocCount() == leaf.maxDoc()) {
      return CandidateFilter.ALL;
    }
    var batch = batchMembership(points, lower, upper, timeout);
    if (countMemory == null) {
      return batch;
    }
    // Count batches run serially. Allocate an optional leaf bitmap only after all mandatory
    // filter clauses have reserved memory, so a cache cannot prevent the query from running.
    return new CandidateFilter() {
      private @Nullable CandidateFilter selected;

      @Override
      public void test(int[] docs, boolean[] matches) throws IOException {
        if (this.selected == null) {
          this.selected =
              countMemory.tryReserve(
                      64L + Long.BYTES * (long) FixedBitSet.bits2words(leaf.maxDoc()))
                  ? bitmapMembership(points, lower, upper, timeout, leaf.maxDoc())
                  : batch;
        }
        this.selected.test(docs, matches);
      }
    };
  }

  private static CandidateFilter bitmapMembership(
      PointValues points, byte[] lower, byte[] upper, @Nullable QueryTimeout timeout, int maxDoc)
      throws IOException {
    var members = new FixedBitSet(maxDoc);
    intersect(points, lower, upper, timeout, members::set);
    return (docs, matches) -> {
      for (int i = 0; i < docs.length; i++) {
        matches[i] = members.get(docs[i]);
      }
    };
  }

  private static CandidateFilter batchMembership(
      PointValues points, byte[] lower, byte[] upper, @Nullable QueryTimeout timeout) {
    return (docs, matches) -> {
      Arrays.fill(matches, false);
      if (docs.length == 0) {
        return;
      }
      var candidates = new FixedBitSet(BUCKETS);
      for (int doc : docs) {
        candidates.set(doc & (BUCKETS - 1));
      }
      var batch =
          new IntConsumer() {
            int remaining = docs.length;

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
        intersect(points, lower, upper, timeout, batch);
      } catch (CollectionTerminatedException allMatched) {
        // Remaining cells cannot change any result in this batch.
      }
    };
  }

  private static void intersect(
      PointValues points,
      byte[] lower,
      byte[] upper,
      @Nullable QueryTimeout timeout,
      IntConsumer accept)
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
          public void visit(int doc) {
            checkVisit();
            accept.accept(doc);
          }

          @Override
          public void visit(int doc, byte[] value) {
            checkVisit();
            if (Arrays.compareUnsigned(value, lower) >= 0
                && Arrays.compareUnsigned(value, upper) <= 0) {
              accept.accept(doc);
            }
          }

          @Override
          public Relation compare(byte[] min, byte[] max) {
            checkTime();
            return PointRangeMembership.compare(lower, upper, min, max);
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

  private PointRangeMembership() {}
}
