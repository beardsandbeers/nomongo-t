package com.xgen.mongot.index.lucene.streaming;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CancellationException;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.ConjunctionUtils;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.Bits;
import org.jetbrains.annotations.Nullable;

/** Count eligible live documents on the pinned snapshot without consuming the ranked frontier. */
final class StreamingMatchCount {
  private static final int BATCH = 256;

  static TotalHits count(
      IndexSearcher searcher,
      String field,
      VectorEncoding encoding,
      @Nullable Query filter,
      long stopAfter)
      throws IOException {
    QueryTimeout deadline = searcher.getTimeout();
    QueryTimeout timeout =
        () -> {
          QueryCancellation.check();
          if (Thread.currentThread().isInterrupted()) {
            throw new CancellationException("Vector count interrupted");
          }
          return deadline != null && deadline.shouldExit();
        };
    @Var long total = 0;
    for (var ctx : searcher.getIndexReader().leaves()) {
      checkTime(timeout);
      total += countLeaf(ctx, field, encoding, filter, stopAfter - total, timeout);
      if (total >= stopAfter) {
        checkTime(timeout);
        return new TotalHits(total, TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);
      }
    }
    checkTime(timeout);
    return new TotalHits(total, TotalHits.Relation.EQUAL_TO);
  }

  private static long countLeaf(
      LeafReaderContext ctx,
      String field,
      VectorEncoding encoding,
      @Nullable Query filter,
      long stopAfter,
      QueryTimeout timeout)
      throws IOException {
    var leaf = ctx.reader();
    var info = leaf.getFieldInfos().fieldInfo(field);
    if (info == null || !info.hasVectorValues() || info.getVectorEncoding() != encoding) {
      return 0;
    }
    KnnVectorValues vectors =
        encoding == VectorEncoding.FLOAT32
            ? leaf.getFloatVectorValues(field)
            : leaf.getByteVectorValues(field);
    if (vectors == null) {
      return 0;
    }
    var local = new IndexSearcher(leaf);
    local.setQueryCache(null);
    local.setTimeout(timeout);
    try (var memory = new DeepStreamMemory()) {
      var lead = CandidateFilter.smallLead(ctx, filter, BATCH, timeout);
      var membership =
          CandidateFilter.compile(
              local, leaf.getContext(), filter, memory, lead == null && vectors.size() > BATCH);
      if (membership == CandidateFilter.NONE) {
        return 0;
      }
      if (membership == CandidateFilter.ALL) {
        if (!leaf.hasDeletions()) {
          return vectors.size();
        }
        if (vectors.size() == leaf.maxDoc()) {
          return leaf.numDocs();
        }
      }
      var vectorDocs = vectors.iterator();
      var candidates =
          lead == null
              ? vectorDocs
              : ConjunctionUtils.intersectIterators(List.of(vectorDocs, lead));
      return countBatches(candidates, leaf.getLiveDocs(), membership, stopAfter, timeout);
    }
  }

  private static long countBatches(
      DocIdSetIterator docs,
      @Nullable Bits live,
      CandidateFilter membership,
      long stopAfter,
      QueryTimeout timeout)
      throws IOException {
    var ids = new int[BATCH];
    var matches = new boolean[BATCH];
    @Var long total = 0;
    @Var int size = 0;
    @Var int visited = 0;
    for (int doc = docs.nextDoc(); ; doc = docs.nextDoc()) {
      if ((visited++ & 255) == 0) {
        checkTime(timeout);
      }
      if (doc != DocIdSetIterator.NO_MORE_DOCS && (live == null || live.get(doc))) {
        ids[size++] = doc;
      }
      if (size == BATCH || doc == DocIdSetIterator.NO_MORE_DOCS) {
        if (size > 0) {
          membership.test(size == BATCH ? ids : Arrays.copyOf(ids, size), matches);
          for (int i = 0; i < size; i++) {
            if (matches[i]) {
              total++;
            }
          }
        }
        if (total >= stopAfter || doc == DocIdSetIterator.NO_MORE_DOCS) {
          return total;
        }
        size = 0;
      }
    }
  }

  private static void checkTime(QueryTimeout timeout) {
    if (timeout.shouldExit()) {
      throw new DeadlineExceededException();
    }
  }

  private StreamingMatchCount() {}
}
