package com.xgen.mongot.index.lucene;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.ScoreDetails;
import com.xgen.mongot.index.lucene.query.ScoreDetailsWrappedQuery;
import com.xgen.mongot.index.lucene.query.custom.WrappedKnnQuery;
import com.xgen.mongot.index.lucene.streaming.StreamingKnnQuery;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.lang.ref.Reference;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.lucene.sandbox.search.TermAutomatonQuery;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class LuceneScoreDetailsManager {
  private static final Logger LOG = LoggerFactory.getLogger(LuceneScoreDetailsManager.class);
  private final Query luceneQuery;

  LuceneScoreDetailsManager(Query luceneQuery) {
    this.luceneQuery = luceneQuery;
  }

  /**
   * Catching the {@link NullPointerException} below in {@link IndexSearcher#explain(Query, int)}
   * addresses the following situation that could arise in the future if these steps occurred:
   *
   * <p>We add support to Atlas Search for a new type of query. This query, like compound or
   * embedded queries, can nest other queries, and its weight's explain() method calls the nested
   * query's weight's explain() method.
   *
   * <p>Custom logic is not added for this new query in {@link ScoreDetailsWrappedQuery#wrap(Query)}
   * that would otherwise ensure the query is fully wrapped with {@link ScoreDetailsWrappedQuery}
   * inside-out.
   *
   * <p>A user runs score explain over this query when it nests a synonym query ({@link
   * TermAutomatonQuery.TermAutomatonWeight#explain(org.apache.lucene.index.LeafReaderContext, int)}
   * returns null). Now, instead of crashing with an NPE, it would be caught and a placeholder
   * explanation for the query would be returned instead.
   */
  List<ScoreDetails> getScoreDetails(IndexSearcher indexSearcher, TopDocs topDocs) {
    var scoredQuery =
        this.luceneQuery instanceof WrappedKnnQuery wrapped ? wrapped.getQuery() : this.luceneQuery;
    if (scoredQuery instanceof StreamingKnnQuery.Resumable stream && stream.isOpenEnded()) {
      // The pinned walk already computed the final similarity score for each admitted hit.
      return Arrays.stream(topDocs.scoreDocs)
          .map(hit -> new ScoreDetails(hit.score, "Vector similarity", List.of()))
          .toList();
    }
    if (topDocs.scoreDocs.length == 0) {
      return List.of();
    }
    var hits = topDocs.scoreDocs;
    var results = new ScoreDetails[hits.length];
    String description = this.luceneQuery.toString();
    @Var ScoreDetailsWrappedQuery wrapped = null;
    @Var int first = 0;
    @Var Query prepared;
    // Preparation failure belongs to the next hit in result order. Preserve existing
    // retries, including reuse of a wrapper whose rewrite failed.
    while (true) {
      try {
        if (wrapped == null) {
          wrapped = ScoreDetailsWrappedQuery.wrap(this.luceneQuery);
        }
        prepared = indexSearcher.rewrite(wrapped);
        break;
      } catch (ComputedFields.EvaluationException
          | NullPointerException
          | IOException
          | UnsupportedOperationException e) {
        results[first] = fallback(hits[first], description, e);
      }
      // Failed preparation can consume the whole batch without reaching an explanation.
      QueryCancellation.check();
      if (++first == hits.length) {
        return List.of(results);
      }
    }

    var workers =
        first == 0 && hits.length > 1 && prepared instanceof ScoreDetailsWrappedQuery query
            ? query.tokenWorkers()
            : List.of();
    try {
      var order = workers.isEmpty() ? null : documentOrder(hits);
      for (int i = first; i < hits.length; i++) {
        QueryCancellation.check();
        int slot = order == null ? i : (int) order[i];
        var hit = hits[slot];
        Explanation detail;
        try {
          detail = indexSearcher.explain(prepared, hit.doc);
        } catch (ComputedFields.EvaluationException
            | NullPointerException
            | IOException
            | UnsupportedOperationException e) {
          results[slot] = fallback(hit, description, e);
          continue;
        }
        results[slot] =
            detail == null
                ? new ScoreDetails(hit.score, description, List.of())
                : createScoreDetails(detail);
      }
      return List.of(results);
    } finally {
      // Each explain call releases its own accessor. Keep the weakly cached workers
      // alive between hits, even if the VM collects those accessors during replay.
      Reference.reachabilityFence(workers);
    }
  }

  // Lucene global document IDs group hits by leaf. Preserve the original slot as the
  // tie-breaker and leave TopDocs in the order used by projection, highlights and paging.
  private static long @Nullable [] documentOrder(ScoreDoc[] hits) {
    for (int i = 1; i < hits.length; i++) {
      if ((i & 255) == 0) {
        QueryCancellation.check();
      }
      if (hits[i].doc < hits[i - 1].doc) {
        var order = new long[hits.length];
        for (int slot = 0; slot < hits.length; slot++) {
          if ((slot & 255) == 0) {
            QueryCancellation.check();
          }
          order[slot] = ((long) hits[slot].doc << 32) | slot;
        }
        QueryCancellation.check();
        Arrays.sort(order);
        return order;
      }
    }
    return null;
  }

  private static ScoreDetails fallback(ScoreDoc hit, String description, Exception cause) {
    if (cause instanceof ComputedFields.EvaluationException) {
      // An isolated filter can reach an optional expression skipped during collection.
      return new ScoreDetails(
          hit.score, "Collected score (computed clause details unavailable)", List.of());
    }
    if (cause instanceof NullPointerException) {
      LOG.atWarn()
          .addKeyValue("exceptionMessage", cause.getMessage())
          .log(
              "IndexSearcher.explain raised a NullPointerException when generating score details.");
    } else {
      LOG.warn("Could not generate explanation on query.", cause);
    }
    return new ScoreDetails(hit.score, description, List.of());
  }

  private static ScoreDetails createScoreDetails(Explanation explanation) {
    return new ScoreDetails(
        explanation.getValue().floatValue(),
        explanation.getDescription(),
        Arrays.stream(explanation.getDetails())
            .map(LuceneScoreDetailsManager::createScoreDetails)
            .collect(Collectors.toUnmodifiableList()));
  }

  public static Optional<LuceneScoreDetailsManager> getScoreDetailsManagerIfPresent(
      boolean scoreDetails, Query luceneQuery, QueryOptimizationFlags queryOptimizationFlags) {
    return !queryOptimizationFlags.omitSearchDocumentResults() && scoreDetails
        ? Optional.of(new LuceneScoreDetailsManager(luceneQuery))
        : Optional.empty();
  }
}
