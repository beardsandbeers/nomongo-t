package com.xgen.mongot.index.lucene;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.xgen.mongot.cursor.batch.BatchSizeStrategySelector;
import com.xgen.mongot.cursor.batch.QueryCursorOptions;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.lucene.streaming.RankedVectorCursor;
import com.xgen.mongot.index.lucene.streaming.StreamingKnnQuery;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.counts.Count;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.TotalHits;
import org.bson.BsonDocument;
import org.junit.Test;
import org.mockito.MockMakers;

public class LuceneStreamingSearchManagerTest {
  @Test
  public void initialSearch_metadataPlanner_doesNotExecuteCount() throws Exception {
    var query = mock(StreamingKnnQuery.Floats.class, withSettings().mockMaker(MockMakers.INLINE));
    var ref = mock(LuceneIndexSearcherReference.class);
    var searcher = mock(LuceneIndexSearcher.class);
    when(ref.getIndexSearcher()).thenReturn(searcher);
    when(query.countMatches(searcher, Long.MAX_VALUE))
        .thenReturn(new TotalHits(307, TotalHits.Relation.EQUAL_TO));
    var manager =
        new LuceneStreamingSearchManager(
            new ConstantScoreQuery(query), Optional.of(new Count(Count.Type.TOTAL, 1000)));

    try (var explain =
        Explain.setup(Optional.of(Explain.Verbosity.QUERY_PLANNER), Optional.of(1))) {
      var result = manager.initialSearch(ref, 8);
      assertThat(result.topDocs.scoreDocs).isEmpty();
      assertThat(result.luceneExhausted).isTrue();
    }

    verify(query, never()).countMatches(searcher, Long.MAX_VALUE);
    verify(query, never()).openOnPinnedReader(searcher);
  }

  @Test
  public void oversizedNativeFirstBatch_leavesUndeliveredHitsOnTheCursor() throws Exception {
    int total = LuceneStreamingSearchManager.MAX_PAGE_HITS * 2;
    var emitted = new AtomicInteger();
    var cursor = mock(RankedVectorCursor.class, withSettings().mockMaker(MockMakers.INLINE));
    when(cursor.poll(anyInt(), anyInt()))
        .thenAnswer(
            call -> {
              int requested = call.getArgument(0);
              int length = Math.min(Math.min(requested, 256), total - emitted.get());
              var hits = new ArrayList<RankedVectorCursor.Hit>(length);
              for (int i = 0; i < length; i++) {
                hits.add(new RankedVectorCursor.Hit(emitted.getAndIncrement(), 1f));
              }
              return new RankedVectorCursor.Batch(hits, emitted.get() == total);
            });
    var query = mock(StreamingKnnQuery.Floats.class, withSettings().mockMaker(MockMakers.INLINE));
    var ref = mock(LuceneIndexSearcherReference.class);
    var searcher = mock(LuceneIndexSearcher.class);
    when(ref.getIndexSearcher()).thenReturn(searcher);
    when(query.openOnPinnedReader(searcher)).thenReturn(cursor);
    var manager = new LuceneStreamingSearchManager(query, Optional.empty());
    var options = new QueryCursorOptions(Optional.empty(), Optional.of(Integer.MAX_VALUE), false);
    var parsed =
        VectorSearchQuery.fromBson(
            BsonDocument.parse("{index:'native',path:'v',queryVector:[1,0],stream:true}"));
    var strategy = BatchSizeStrategySelector.forQuery(parsed, options);

    var initial = manager.initialSearch(ref, strategy.adviseNextBatchSize());

    assertThat(emitted.get()).isAtMost(LuceneStreamingSearchManager.MAX_PAGE_HITS);
    assertThat(initial.luceneExhausted).isFalse();
    var first = initial.topDocs.scoreDocs;
    assertThat(first.length).isAtLeast(1);
    var next = manager.getMoreTopDocs(ref, first[first.length - 1], 1);
    assertThat(next.scoreDocs).hasLength(1);
    assertThat(next.scoreDocs[0].doc).isEqualTo(first.length);

    // The walk reaches EOF while offering this page. BSON accepts only its first hit.
    var last = manager.getMoreTopDocs(ref, next.scoreDocs[0], Integer.MAX_VALUE);
    assertThat(manager.isLastPage(last, Integer.MAX_VALUE)).isTrue();
    var smaller = manager.getMoreTopDocs(ref, last.scoreDocs[0], 1);
    assertThat(smaller.scoreDocs[0].doc).isEqualTo(last.scoreDocs[0].doc + 1);
    assertThat(manager.isLastPage(smaller, 1)).isFalse();
    var suffix = manager.getMoreTopDocs(ref, smaller.scoreDocs[0], Integer.MAX_VALUE);
    assertThat(manager.isLastPage(suffix, Integer.MAX_VALUE)).isTrue();
    assertThat(suffix.scoreDocs[0].doc).isEqualTo(smaller.scoreDocs[0].doc + 1);
    assertThat(suffix.scoreDocs[suffix.scoreDocs.length - 1].doc).isEqualTo(total - 1);
  }

  @Test
  public void getMore_exactCountStopsTraversal_retainsHitsPastByteCutoff() throws Exception {
    var cursor = mock(RankedVectorCursor.class, withSettings().mockMaker(MockMakers.INLINE));
    when(cursor.poll(2, 256))
        .thenReturn(
            new RankedVectorCursor.Batch(
                List.of(new RankedVectorCursor.Hit(0, 1f), new RankedVectorCursor.Hit(1, 0.5f)),
                false));
    var query = mock(StreamingKnnQuery.Floats.class, withSettings().mockMaker(MockMakers.INLINE));
    var ref = mock(LuceneIndexSearcherReference.class);
    var searcher = mock(LuceneIndexSearcher.class);
    when(ref.getIndexSearcher()).thenReturn(searcher);
    when(query.openOnPinnedReader(searcher)).thenReturn(cursor);
    when(query.countMatches(searcher, Long.MAX_VALUE))
        .thenReturn(new TotalHits(2, TotalHits.Relation.EQUAL_TO));
    var manager =
        new LuceneStreamingSearchManager(query, Optional.of(new Count(Count.Type.TOTAL, 1000)));

    var initial = manager.initialSearch(ref, 8);

    assertThat(initial.luceneExhausted).isTrue();
    assertThat(initial.topDocs.scoreDocs).hasLength(2);
    verify(cursor).close();
    // The byte limit allowed the producer to return only the first hit.
    var suffix = manager.getMoreTopDocs(ref, initial.topDocs.scoreDocs[0], 1);
    assertThat(suffix.scoreDocs).hasLength(1);
    assertThat(suffix.scoreDocs[0].doc).isEqualTo(1);
    assertThat(manager.isLastPage(suffix, 1)).isTrue();
  }

  @Test
  public void initialSearch_metadataOnly_returnsCountWithoutOpeningRankedCursor() throws Exception {
    var query = mock(StreamingKnnQuery.Floats.class, withSettings().mockMaker(MockMakers.INLINE));
    var ref = mock(LuceneIndexSearcherReference.class);
    var searcher = mock(LuceneIndexSearcher.class);
    when(ref.getIndexSearcher()).thenReturn(searcher);
    var total = new TotalHits(307, TotalHits.Relation.EQUAL_TO);
    when(query.countMatches(searcher, Long.MAX_VALUE)).thenReturn(total);
    var manager =
        new LuceneStreamingSearchManager(
            new ConstantScoreQuery(query), Optional.of(new Count(Count.Type.TOTAL, 1000)));

    var result = manager.initialSearch(ref, Integer.MAX_VALUE);

    assertThat(result.topDocs.totalHits).isEqualTo(total);
    assertThat(result.topDocs.scoreDocs).isEmpty();
    assertThat(result.luceneExhausted).isTrue();
    verify(query, never()).openOnPinnedReader(searcher);
  }
}
