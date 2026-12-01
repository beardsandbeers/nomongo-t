package com.xgen.mongot.index.lucene;

import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.query.custom.WrappedKnnQuery;
import com.xgen.mongot.index.lucene.streaming.RankedVectorCursor;
import com.xgen.mongot.index.lucene.streaming.StreamingKnnQuery;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.counts.Count;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Optional;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.jetbrains.annotations.Nullable;

/**
 * Keeps one resumable walk and the last offered page. A byte-limited batch may consume only a
 * prefix.
 */
final class LuceneStreamingSearchManager
    implements LuceneSearchManager<LuceneSearchManager.QueryInfo> {
  // The byte limit is applied after hydration. Bound the number of unencoded hits per reader.
  static final int MAX_PAGE_HITS = 1024;
  private final Query query;
  private final boolean countOnly;
  private final Optional<Count> count;
  private @Nullable TotalHits resultCount;
  private @Nullable RankedVectorCursor cursor;
  private final ArrayDeque<ScoreDoc> page = new ArrayDeque<>();
  private boolean exhausted;
  private long discovered;
  private long startupNanos;
  private long collectionNanos;

  LuceneStreamingSearchManager(Query query, Optional<Count> count) {
    this.count = count;
    this.countOnly = count.isPresent() && query instanceof ConstantScoreQuery;
    var scored = this.countOnly ? ((ConstantScoreQuery) query).getQuery() : query;
    this.query = scored instanceof WrappedKnnQuery wrapped ? wrapped.getQuery() : scored;
  }

  @Override
  public boolean permitsScoreInversions() {
    return true;
  }

  @Override
  public boolean isLastPage(TopDocs offered, int requested) {
    return this.exhausted && offered.scoreDocs.length == this.page.size();
  }

  @Override
  public QueryInfo initialSearch(LuceneIndexSearcherReference ref, int size)
      throws IOException, InvalidQueryException {
    if (LuceneVectorSearchManager.matchesNoDocuments(this.query)) {
      return completedWithoutHits(null);
    }
    if (!(this.query instanceof StreamingKnnQuery.Resumable stream)) {
      throw new InvalidQueryException(
          "Open-ended vector search requires a root HNSW query with vector similarity scoring");
    }
    long start = System.nanoTime();
    if (this.count.isPresent()) {
      var requested = this.count.get();
      long stopAfter =
          requested.type() == Count.Type.TOTAL ? Long.MAX_VALUE : (long) requested.threshold() + 1;
      this.resultCount = stream.countMatches(ref.getIndexSearcher(), stopAfter);
      if (this.resultCount.value() == 0
          && this.resultCount.relation() == TotalHits.Relation.EQUAL_TO) {
        return completedWithoutHits(this.resultCount);
      }
    }
    if (this.countOnly
        || Explain.getQueryInfo()
            .filter(info -> info.getVerbosity() == Explain.Verbosity.QUERY_PLANNER)
            .isPresent()) {
      return completedWithoutHits(this.resultCount);
    }
    this.cursor = stream.openOnPinnedReader(ref.getIndexSearcher());
    ref.attachCursor(this.cursor);
    this.startupNanos = System.nanoTime() - start;
    return new QueryInfo(next(size), this.exhausted);
  }

  private static QueryInfo completedWithoutHits(@Nullable TotalHits count) {
    var hits = count == null ? new TotalHits(0, TotalHits.Relation.EQUAL_TO) : count;
    return new QueryInfo(new TopDocs(hits, new ScoreDoc[0]), true);
  }

  @Override
  public TopDocs getMoreTopDocs(LuceneIndexSearcherReference ref, ScoreDoc after, int size)
      throws IOException {
    QueryCancellation.check();
    if (!this.page.contains(after)) {
      throw new IllegalStateException("Unknown stream continuation");
    }
    // An empty page leaves the producer's last delivered hit unchanged.
    if (size > 0) {
      while (this.page.removeFirst() != after) {
        // Discard the consumed prefix, retaining every hit past the BSON cutoff.
      }
    }
    return next(size);
  }

  private TopDocs next(int requested) throws IOException {
    long start = System.nanoTime();
    int size = Math.min(requested, MAX_PAGE_HITS);
    var stream = this.cursor;
    while (this.page.size() < size && stream != null && !this.exhausted) {
      QueryCancellation.check();
      var batch = stream.poll(size - this.page.size(), 256);
      for (var hit : batch.hits()) {
        this.page.addLast(new ScoreDoc(hit.doc(), hit.score()));
      }
      this.discovered += batch.hits().size();
      this.exhausted = batch.exhausted();
    }
    if (stream != null) {
      this.collectionNanos += System.nanoTime() - start;
      stream.explainPage(this.startupNanos, this.collectionNanos);
      if (this.exhausted) {
        stream.close();
        this.cursor = null;
      }
    }
    var offered = new ScoreDoc[Math.min(size, this.page.size())];
    var iter = this.page.iterator();
    for (int i = 0; i < offered.length; i++) {
      offered[i] = iter.next();
    }
    var hits =
        this.resultCount != null && !this.exhausted && this.resultCount.value() >= this.discovered
            ? this.resultCount
            : new TotalHits(
                this.discovered,
                this.exhausted
                    ? TotalHits.Relation.EQUAL_TO
                    : TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);
    return new TopDocs(hits, offered);
  }
}
