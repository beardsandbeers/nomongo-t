package com.xgen.mongot.index.lucene;

import com.xgen.mongot.index.query.InvalidQueryException;
import java.io.IOException;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;

public interface LuceneSearchManager<T> {

  class QueryInfo {
    public final TopDocs topDocs;
    public final boolean luceneExhausted;

    public QueryInfo(TopDocs topDocs, boolean luceneExhausted) {
      this.topDocs = topDocs;
      this.luceneExhausted = luceneExhausted;
    }
  }

  /** Whether this manager pages over a pinned, incrementally explored vector graph. */
  default boolean isResumableVectorStream() {
    return false;
  }

  /** Reports a terminal failure when the offered page has no hits to deliver. */
  default void checkEmptyPageFailure() {}

  /** Whether the last offered getMore page includes the end of the result set. */
  default boolean isLastPage(TopDocs page, int requested) {
    return page.scoreDocs.length < requested;
  }

  T initialSearch(LuceneIndexSearcherReference searcherReference, int batchSize)
      throws IOException, InvalidQueryException;

  TopDocs getMoreTopDocs(
      LuceneIndexSearcherReference searcherReference, ScoreDoc lastScoreDoc, int batchSize)
      throws IOException;
}
