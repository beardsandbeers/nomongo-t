package com.xgen.mongot.index.lucene.streaming;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.concurrent.CancellationException;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues.Relation;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PointInSetQuery;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.Bits;
import org.jetbrains.annotations.Nullable;

/** Count eligible live documents on the pinned snapshot without consuming the ranked frontier. */
final class StreamingMatchCount {
  private static final int BATCH = 256;
  // Covers the default lower-bound threshold. Exact and larger counts use the paged intersection.
  private static final int MAX_TRACKED_MATCHES = 1024;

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
    if (vectors == null || vectors.size() == 0) {
      return 0;
    }
    // A dense, undeleted vector field makes a term's document frequency the exact intersection.
    // On sparse or deleted segments this same shortcut would count ineligible documents.
    var predicate = CandidateFilter.postingsPredicate(filter);
    if (predicate instanceof TermQuery term
        && vectors.size() == leaf.maxDoc()
        && !leaf.hasDeletions()) {
      return leaf.docFreq(term.getTerm());
    }
    var matchSource = stopAfter <= MAX_TRACKED_MATCHES ? matchSource(filter, timeout) : null;
    boolean direct =
        matchSource != null
            && (matchSource == predicate || matchSource == CandidateFilter.unwrap(filter));
    var lead =
        direct ? null : CandidateFilter.postingsLead(ctx, filter, vectors.size(), timeout, true);
    if (lead != null && lead.cost() == 0) {
      return 0;
    }
    var local = new IndexSearcher(leaf);
    local.setQueryCache(null);
    local.setTimeout(timeout);
    try (var memory = new DeepStreamMemory()) {
      // Take a selected postings lead when checking a small term set or when a point
      // intersection fits in one batch. Wide term sets would still need a full bitmap.
      if (matchSource != null
          && (lead == null
              || (matchSource instanceof TermInSetQuery terms
                  ? terms.getTermsCount() > CandidateFilter.MAX_TERM_ITERATORS
                  : lead.cost() > BATCH))) {
        var remainder =
            CandidateFilter.compileAfterMatch(
                local, leaf.getContext(), filter, memory, true, matchSource);
        return countFromMatches(
            leaf, vectors, matchSource, remainder, lead, (int) stopAfter, timeout, memory);
      }
      var membership =
          predicate != null && lead != null
              ? CandidateFilter.ALL
              : CandidateFilter.compile(
                  local,
                  leaf.getContext(),
                  filter,
                  memory,
                  vectors.size() > BATCH && (lead == null || lead.cost() > BATCH));
      return countWithMembership(leaf, vectors, lead, membership, stopAfter, timeout);
    }
  }

  private static long countWithMembership(
      LeafReader leaf,
      KnnVectorValues vectors,
      @Nullable CandidateFilter.PostingsLead lead,
      CandidateFilter membership,
      long stopAfter,
      QueryTimeout timeout)
      throws IOException {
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
    var candidates = lead == null ? vectors.iterator() : lead.iterator(null);
    var requiredVectors =
        lead != null && vectors.size() < leaf.maxDoc() ? vectors.iterator() : null;
    return countBatches(
        candidates, requiredVectors, leaf.getLiveDocs(), membership, stopAfter, timeout);
  }

  /** Only a required clause can supply a complete set of candidates for the Boolean predicate. */
  private static @Nullable Query matchSource(@Nullable Query filter, QueryTimeout timeout) {
    var query = CandidateFilter.unwrap(filter);
    if (query instanceof PointRangeQuery || query instanceof PointInSetQuery) {
      return query;
    }
    if (CandidateFilter.postingsPredicate(query) instanceof TermInSetQuery terms) {
      return terms;
    }
    if (query instanceof BooleanQuery compound) {
      for (var clause : compound) {
        checkTime(timeout);
        if (clause.isRequired()) {
          var source = matchSource(clause.query(), timeout);
          if (source != null) {
            return source;
          }
        }
      }
    }
    return null;
  }

  private static long countFromMatches(
      LeafReader leaf,
      KnnVectorValues vectors,
      Query source,
      CandidateFilter remainder,
      @Nullable CandidateFilter.PostingsLead lead,
      int stopAfter,
      QueryTimeout timeout,
      DeepStreamMemory memory)
      throws IOException {
    if (remainder == CandidateFilter.NONE) {
      return 0;
    }
    var counter = new MatchCounter(leaf, vectors, remainder, stopAfter);
    try {
      if (source instanceof TermInSetQuery terms) {
        CandidateFilter.visitTermSet(leaf, terms, timeout, counter.sparse, counter::acceptVector);
      } else {
        var points = PointMembership.select(leaf, source, timeout, memory);
        if (points == null) {
          return 0;
        }
        var coverage = points.coverage(leaf.maxDoc());
        if (coverage == Relation.CELL_OUTSIDE_QUERY) {
          return 0;
        }
        if (coverage == Relation.CELL_INSIDE_QUERY) {
          return countWithMembership(leaf, vectors, lead, remainder, stopAfter, timeout);
        }
        points.visitMatches(timeout, counter::accept);
      }
      counter.flush();
    } catch (CollectionTerminatedException enoughMatches) {
      // The requested threshold or the leaf's vector population has been confirmed.
    }
    return counter.matched.size();
  }

  private static final class MatchCounter {
    private final @Nullable Bits live;
    private final @Nullable KnnVectorValues sparse;
    private final CandidateFilter remainder;
    private final int stopAfter;
    private final HashSet<Integer> matched = new HashSet<>();
    private final int[] pending = new int[BATCH];
    private final boolean[] passes = new boolean[BATCH];
    private int size;

    MatchCounter(
        LeafReader leaf, KnnVectorValues vectors, CandidateFilter remainder, int stopAfter) {
      this.live = leaf.getLiveDocs();
      this.sparse = vectors.size() == leaf.maxDoc() ? null : vectors;
      this.remainder = remainder;
      // This bounds only the leaf walk. The caller still uses the original request threshold.
      this.stopAfter = Math.min(stopAfter, vectors.size());
    }

    void accept(int doc) throws IOException {
      if (this.sparse == null || hasVector(this.sparse, doc)) {
        acceptVector(doc);
      }
    }

    void acceptVector(int doc) throws IOException {
      if ((this.live != null && !this.live.get(doc)) || this.matched.contains(doc)) {
        return;
      }
      if (this.remainder == CandidateFilter.ALL) {
        remember(doc);
        return;
      }
      this.pending[this.size++] = doc;
      if (this.size == this.pending.length) {
        flush();
      }
    }

    private void remember(int doc) {
      this.matched.add(doc);
      if (this.matched.size() == this.stopAfter) {
        throw new CollectionTerminatedException();
      }
    }

    void flush() throws IOException {
      if (this.size == 0) {
        return;
      }
      Arrays.sort(this.pending, 0, this.size);
      @Var int unique = 1;
      for (int i = 1; i < this.size; i++) {
        if (this.pending[i] != this.pending[unique - 1]) {
          this.pending[unique++] = this.pending[i];
        }
      }
      this.remainder.test(
          unique == this.pending.length ? this.pending : Arrays.copyOf(this.pending, unique),
          this.passes);
      for (int i = 0; i < unique; i++) {
        if (this.passes[i]) {
          remember(this.pending[i]);
        }
      }
      this.size = 0;
    }

    private static boolean hasVector(KnnVectorValues vectors, int doc) {
      @Var int lo = 0;
      @Var int hi = vectors.size() - 1;
      while (lo <= hi) {
        int mid = (lo + hi) >>> 1;
        int candidate = vectors.ordToDoc(mid);
        if (candidate == doc) {
          return true;
        }
        if (candidate < doc) {
          lo = mid + 1;
        } else {
          hi = mid - 1;
        }
      }
      return false;
    }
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
          int[] batch = size == BATCH ? ids : Arrays.copyOf(ids, size);
          long remaining = stopAfter - total;
          if (remaining <= size) {
            membership.test(batch, matches, (int) remaining);
          } else {
            membership.test(batch, matches);
          }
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
