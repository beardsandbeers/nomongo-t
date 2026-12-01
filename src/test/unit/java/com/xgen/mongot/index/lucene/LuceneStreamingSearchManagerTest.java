package com.xgen.mongot.index.lucene;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.xgen.mongot.cursor.batch.BatchSizeStrategy;
import com.xgen.mongot.cursor.batch.BatchSizeStrategySelector;
import com.xgen.mongot.cursor.batch.QueryCursorOptions;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.lucene.streaming.RankedVectorCursor;
import com.xgen.mongot.index.lucene.streaming.StreamingKnnQuery;
import com.xgen.mongot.index.query.VectorSearchQuery;
import java.util.ArrayList;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.bson.BsonDocument;
import org.junit.Test;
import org.mockito.MockMakers;

public class LuceneStreamingSearchManagerTest {
  @Test
  public void oversizedNativeFirstBatch_leavesUndeliveredHitsOnTheCursor() throws Exception {
    int total = BatchSizeStrategy.MAXIMUM_BATCH_SIZE * 2;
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

    assertThat(emitted.get()).isAtMost(BatchSizeStrategy.MAXIMUM_BATCH_SIZE);
    assertThat(initial.luceneExhausted).isFalse();
    var first = initial.topDocs.scoreDocs;
    assertThat(first.length).isAtLeast(1);
    var next = manager.getMoreTopDocs(ref, first[first.length - 1], 1);
    assertThat(next.scoreDocs).hasLength(1);
    assertThat(next.scoreDocs[0].doc).isEqualTo(first.length);
  }
}
