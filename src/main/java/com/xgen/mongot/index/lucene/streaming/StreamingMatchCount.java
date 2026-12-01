package com.xgen.mongot.index.lucene.streaming;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.CancellationException;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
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
    // A dense, undeleted vector field makes a term's document frequency the exact intersection.
    // On sparse or deleted segments this same shortcut would count ineligible documents.
    var term = singleTerm(filter);
    if (term != null && vectors.size() == leaf.maxDoc() && !leaf.hasDeletions()) {
      return leaf.docFreq(term.getTerm());
    }
    var lead = CandidateFilter.postingsLead(ctx, filter, vectors.size(), timeout, true);
    if (lead != null && lead.cost() == 0) {
      return 0;
    }
    var local = new IndexSearcher(leaf);
    local.setQueryCache(null);
    local.setTimeout(timeout);
    try (var memory = new DeepStreamMemory()) {
      var membership =
          term != null && lead != null
              ? CandidateFilter.ALL
              : CandidateFilter.compile(
                  local,
                  leaf.getContext(),
                  filter,
                  memory,
                  vectors.size() > BATCH && (lead == null || lead.cost() > BATCH));
      if (membership == CandidateFilter.NONE) {
        return 0;
      }
      if (membership == CandidateFilter.ALL && lead == null) {
        if (!leaf.hasDeletions()) {
          return vectors.size();
        }
        if (vectors.size() == leaf.maxDoc()) {
          return leaf.numDocs();
        }
      }
      var candidates = lead == null ? vectors.iterator() : lead;
      var requiredVectors =
          lead != null && vectors.size() < leaf.maxDoc() ? vectors.iterator() : null;
      return countBatches(
          candidates, requiredVectors, leaf.getLiveDocs(), membership, stopAfter, timeout);
    }
  }

  private static @Nullable TermQuery singleTerm(@Nullable Query filter) {
    return switch (filter) {
      case TermQuery term -> term;
      case BoostQuery boost -> singleTerm(boost.getQuery());
      case ConstantScoreQuery constant -> singleTerm(constant.getQuery());
      case IndexOrDocValuesQuery alternatives -> singleTerm(alternatives.getIndexQuery());
      case null, default -> null;
    };
  }

  private static long countBatches(
      DocIdSetIterator docs,
      @Nullable DocIdSetIterator requiredVectors,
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
    for (int doc = docs.nextDoc(); ; ) {
      if ((visited++ & 255) == 0) {
        checkTime(timeout);
      }
      // Check cancellation even if the postings and vector IDs never intersect.
      if (doc != DocIdSetIterator.NO_MORE_DOCS && requiredVectors != null) {
        int vectorDoc =
            requiredVectors.docID() < doc ? requiredVectors.advance(doc) : requiredVectors.docID();
        if (vectorDoc > doc) {
          doc = vectorDoc == DocIdSetIterator.NO_MORE_DOCS ? vectorDoc : docs.advance(vectorDoc);
          continue;
        }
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
      doc = docs.nextDoc();
    }
  }

  private static void checkTime(QueryTimeout timeout) {
    if (timeout.shouldExit()) {
      throw new DeadlineExceededException();
    }
  }

  private StreamingMatchCount() {}
}
