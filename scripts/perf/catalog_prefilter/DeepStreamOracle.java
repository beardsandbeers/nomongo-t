import com.xgen.mongot.index.lucene.streaming.RankedVectorCursor;
import com.xgen.mongot.index.lucene.streaming.StreamingKnnQuery;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.operators.ApproximateVectorSearchCriteria;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.SplittableRandom;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.HdrHistogram.Histogram;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.MultiReader;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.NumericUtils;
import org.bson.BsonDocument;

/** Drains the retained-int8 catalog fixture and checks every doc and score. */
public class DeepStreamOracle {
  private static final String FIELD = "vector";
  private static final int QUERY_DIMENSIONS = 4154;

  private static final long LOW_PRICE = NumericUtils.doubleToSortableLong(5);
  private static final long HIGH_PRICE = NumericUtils.doubleToSortableLong(100);

  private record Truth(BitSet matches, float[] scores) {}

  private static Truth exhaustive(MultiReader reader, byte[] query, boolean filterPrice)
      throws Exception {
    var matches = new BitSet(reader.maxDoc());
    float[] scores = new float[reader.maxDoc()];
    for (var leaf : reader.leaves()) {
      var vectors = leaf.reader().getByteVectorValues(FIELD);
      if (vectors == null) {
        continue;
      }
      var live = leaf.reader().getLiveDocs();
      var similarity = leaf.reader().getFieldInfos().fieldInfo(FIELD).getVectorSimilarityFunction();
      var ords = vectors.iterator();
      var prices = filterPrice ? leaf.reader().getNumericDocValues("price") : null;
      for (int doc = ords.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = ords.nextDoc()) {
        boolean priceMatches =
            !filterPrice
                || (prices != null
                    && prices.advanceExact(doc)
                    && prices.longValue() >= LOW_PRICE
                    && prices.longValue() <= HIGH_PRICE);
        if (priceMatches && (live == null || live.get(doc))) {
          int id = doc + leaf.docBase;
          matches.set(id);
          scores[id] = similarity.compare(query, vectors.vectorValue(ords.index()));
        }
      }
    }
    return new Truth(matches, scores);
  }

  private static void validate(
      IndexSearcher searcher,
      byte[] query,
      Truth truth,
      Query filter,
      int pageSize,
      int workUnits,
      int index)
      throws Exception {
    var criteria =
        (ApproximateVectorSearchCriteria)
            VectorSearchQuery.fromBson(
                    BsonDocument.parse(
                        "{index:'catalog',path:'vector',queryVector:[1],stream:true}"))
                .criteria();
    int expected = truth.matches().cardinality();
    var stream =
        new StreamingKnnQuery.Bytes(FIELD, query, 1, filter, criteria.streaming().orElseThrow());
    long countStart = System.nanoTime();
    var count = stream.countMatches(searcher, Long.MAX_VALUE);
    if (count.value() != expected || count.relation() != TotalHits.Relation.EQUAL_TO) {
      throw new AssertionError("Exact count " + count + " disagrees with " + expected);
    }
    System.out.printf(
        "query=%d exactCount=%d countMs=%.1f%n",
        index, count.value(), (System.nanoTime() - countStart) / 1e6);
    long started = System.nanoTime();
    try (var cursor =
        RankedVectorCursor.open(
            searcher, FIELD, query, filter, criteria.streaming().orElseThrow())) {
      int hits = 0;
      int pages = 0;
      long firstPage = 0;
      var deepPollMicros = new Histogram(3);
      Long seed = Long.getLong("oracle.pollSeed");
      var schedule = seed == null ? null : new SplittableRandom(seed ^ index);
      if (seed != null) {
        System.err.printf("query=%d pollSeed=%d%n", index, seed);
      }
      while (true) {
        int requestedHits = schedule == null ? pageSize : 1 + schedule.nextInt(pageSize);
        int requestedWork = schedule == null ? workUnits : 1 + schedule.nextInt(workUnits);
        boolean deep = cursor.cachedNodes() > 250000;
        long pollStart = System.nanoTime();
        var page = cursor.poll(requestedHits, requestedWork);
        if (deep) {
          deepPollMicros.recordValue((System.nanoTime() - pollStart) / 1000);
        }
        if (page.hits().size() > requestedHits) {
          throw new AssertionError("Poll exceeded requested hit count at poll " + pages);
        }
        pages++;
        if (!page.hits().isEmpty() && firstPage == 0) {
          firstPage = System.nanoTime() - started;
        }
        for (var hit : page.hits()) {
          if (!truth.matches().get(hit.doc())) {
            throw new AssertionError("Unexpected or repeated doc " + hit.doc());
          }
          if (Float.floatToIntBits(hit.score())
              != Float.floatToIntBits(truth.scores()[hit.doc()])) {
            throw new AssertionError(
                "Score mismatch at doc "
                    + hit.doc()
                    + ": "
                    + hit.score()
                    + " vs "
                    + truth.scores()[hit.doc()]);
          }
          truth.matches().clear(hit.doc());
          hits++;
        }
        if (page.exhausted()) {
          break;
        }
        if (hits / 250000 > (hits - page.hits().size()) / 250000) {
          System.err.printf(
              "query=%d hits=%d scored=%d elapsed=%.2fs%n",
              index, hits, cursor.cachedNodes(), (System.nanoTime() - started) / 1e9);
        }
      }
      if (hits != expected || !truth.matches().isEmpty() || cursor.cachedNodes() <= 250000) {
        throw new AssertionError("Incomplete deep drain: " + hits + " of " + expected);
      }
      var afterEnd = cursor.poll(1, 1);
      if (!afterEnd.exhausted() || !afterEnd.hits().isEmpty()) {
        throw new AssertionError("Cursor resumed after EOF");
      }
      System.out.printf(
          "query=%d deepPolls=%d deepPollP95us=%d deepPollP99us=%d deepPollMaxUs=%d%n",
          index,
          deepPollMicros.getTotalCount(),
          deepPollMicros.getValueAtPercentile(95),
          deepPollMicros.getValueAtPercentile(99),
          deepPollMicros.getMaxValue());
      System.out.printf(
          "query=%d matches=%d scored=%d polls=%d firstPageMs=%.1f drainSeconds=%.2f%n",
          index,
          hits,
          cursor.cachedNodes(),
          pages,
          firstPage / 1e6,
          (System.nanoTime() - started) / 1e9);
    }
  }

  public static void main(String[] args) {
    try {
      run(args);
    } catch (Exception | AssertionError failure) {
      failure.printStackTrace();
      System.exit(1);
    }
    // The deploy JAR can start a non-daemon tracing scheduler.
    System.exit(0);
  }

  private static void run(String[] args) throws Exception {
    boolean filterPrice = args.length == 4 && args[3].equals("--price-5-to-100");
    if (args.length != 3 && !filterPrice) {
      throw new IllegalArgumentException("Expected leaf0 leaf1 queries.i8 [--price-5-to-100]");
    }
    Query filter =
        filterPrice
            ? new IndexOrDocValuesQuery(
                LongPoint.newRangeQuery("price", LOW_PRICE, HIGH_PRICE),
                NumericDocValuesField.newSlowRangeQuery("price", LOW_PRICE, HIGH_PRICE))
            : null;
    int queryIndex = Integer.getInteger("oracle.queryIndex", 0);
    int concurrent = Integer.getInteger("oracle.concurrentQueries", 1);
    int pageSize = Integer.getInteger("oracle.pageSize", 1024);
    int workUnits = Integer.getInteger("oracle.workUnits", 2048);
    if (queryIndex < 0 || concurrent < 1 || pageSize < 1 || workUnits < 1) {
      throw new IllegalArgumentException(
          "Expected a nonnegative query index and positive concurrency and poll limits");
    }
    System.err.printf(
        "queryIndex=%d concurrentQueries=%d pageSize=%d workUnits=%d%n",
        queryIndex, concurrent, pageSize, workUnits);
    try (var first = FSDirectory.open(Path.of(args[0]));
        var second = FSDirectory.open(Path.of(args[1]));
        var r0 = DirectoryReader.open(first);
        var r1 = DirectoryReader.open(second);
        var all = new MultiReader(new DirectoryReader[] {r0, r1}, false);
        var input = Files.newInputStream(Path.of(args[2]));
        var workers = Executors.newFixedThreadPool(concurrent)) {
      var searcher = new IndexSearcher(all);
      var drains = new ArrayList<Callable<Void>>();
      input.skipNBytes((long) queryIndex * QUERY_DIMENSIONS);
      for (int i = 0; i < concurrent; i++) {
        int index = Math.addExact(queryIndex, i);
        byte[] query = input.readNBytes(QUERY_DIMENSIONS);
        if (query.length != QUERY_DIMENSIONS) {
          throw new IllegalArgumentException("Truncated catalog query vector " + index);
        }
        long start = System.nanoTime();
        var truth = exhaustive(all, query, filterPrice);
        System.err.printf(
            "query=%d oracle=%d elapsed=%.2fs%n",
            index, truth.matches().cardinality(), (System.nanoTime() - start) / 1e9);
        drains.add(
            () -> {
              validate(searcher, query, truth, filter, pageSize, workUnits, index);
              return null;
            });
      }
      for (var drain : workers.invokeAll(drains)) {
        drain.get();
      }
    }
  }
}
