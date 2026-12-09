package com.xgen.mongot.index.lucene;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.cursor.batch.BatchCursorOptions;
import com.xgen.mongot.cursor.batch.BatchSizeStrategy;
import com.xgen.mongot.cursor.batch.QueryCursorOptions;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.BatchProducer;
import com.xgen.mongot.index.CountMergingBatchProducer;
import com.xgen.mongot.index.CountMetaBatchProducer;
import com.xgen.mongot.index.MetaResults;
import com.xgen.mongot.index.MeteredBatchProducer;
import com.xgen.mongot.index.ReaderClosedException;
import com.xgen.mongot.index.SearchIndexReader;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.facet.TokenFacetsStateCache;
import com.xgen.mongot.index.lucene.query.MoreLikeThisQueryFactory.TermSelection;
import com.xgen.mongot.index.query.CollectorQuery;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.OperatorQuery;
import com.xgen.mongot.index.query.Query;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.operators.CompoundOperator;
import com.xgen.mongot.index.query.operators.EmbeddedDocumentOperator;
import com.xgen.mongot.index.query.operators.HasAncestorOperator;
import com.xgen.mongot.index.query.operators.HasRootOperator;
import com.xgen.mongot.index.query.operators.JoinField;
import com.xgen.mongot.index.query.operators.KnnBetaOperator;
import com.xgen.mongot.index.query.operators.MoreLikeThisOperator;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.operators.VectorSearchFilter.OperatorFilter;
import com.xgen.mongot.index.query.operators.VectorSearchOperator;
import com.xgen.mongot.util.Bytes;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.mongot.util.concurrent.DrainingExecutor;
import com.xgen.mongot.util.concurrent.NamedExecutorService;
import com.xgen.mongot.util.regex.RegexInterruptedException;
import com.xgen.mongot.util.regex.RegexLimitExceededException;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.search.TaskExecutor;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;
import org.apache.lucene.util.ThreadInterruptedException;
import org.bson.BsonArray;

/**
 * Takes in multiple LuceneSearchIndexReaders, and dispatch the query properly to each individual
 * reader. This class is thread-safe, but concurrently calling query() and close() on it may cause
 * query() to fail, without crashing mongot or other damaging effects, since some of the underlying
 * readers may have been closed.
 */
public class MultiLuceneSearchIndexReader implements SearchIndexReader {
  private final List<LuceneSearchIndexReader> readers;
  private final DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry;
  private final boolean shouldCollectMultiPartitionEmptyBatchProducer;
  private final Optional<NamedExecutorService> concurrentSearchExecutor;

  MultiLuceneSearchIndexReader(
      List<LuceneSearchIndexReader> readers,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry,
      Optional<NamedExecutorService> concurrentSearchExecutor) {
    var dynamicFeatureFlag = DynamicFeatureFlags.COLLECT_MULTI_PARTITION_EMPTY_SEARCH_PRODUCER;
    this.shouldCollectMultiPartitionEmptyBatchProducer =
        dynamicFeatureFlagRegistry.evaluateClusterInvariant(
            dynamicFeatureFlag.getName(), dynamicFeatureFlag.getFallback());
    Check.checkState(
        readers.size() >= 2,
        "There must be >= 2 underlying readers to construct MultiLuceneSearchIndexReader.");
    this.readers = readers;
    this.dynamicFeatureFlagRegistry = dynamicFeatureFlagRegistry;
    this.concurrentSearchExecutor = concurrentSearchExecutor;
  }

  @Override
  public long collectDocumentIds(
      org.bson.BsonDocument predicate,
      boolean vector,
      boolean all,
      java.util.function.Supplier<DocumentIdConsumer> consumers,
      Runnable check)
      throws IOException, ReaderClosedException, InvalidQueryException {
    @Var long count = 0;
    for (var reader : this.readers) {
      check.run();
      count += reader.collectDocumentIds(predicate, vector, all, consumers, check);
    }
    return count;
  }

  @Override
  public void collectDocumentIds(
      org.bson.BsonDocument predicate,
      boolean vector,
      boolean all,
      java.util.function.Consumer<byte[]> ids,
      Runnable check)
      throws IOException, ReaderClosedException, InvalidQueryException {
    for (var reader : this.readers) {
      check.run();
      reader.collectDocumentIds(predicate, vector, all, ids, check);
    }
  }

  @Override
  public SearchProducerAndMetaResults query(
      Query query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InvalidQueryException, InterruptedException {
    if (query instanceof SearchQuery search
        && containsMoreLikeThis(LuceneSearchIndexReader.getOperator(search))) {
      try (var snapshot = acquireMltSnapshot(query.concurrent())) {
        return snapshot.query(query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags);
      }
    }
    return queryWithSnapshots(
        query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags, Optional.empty());
  }

  private SearchProducerAndMetaResults queryWithSnapshots(
      Query query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<List<QuerySnapshot>> snapshots)
      throws IOException, InvalidQueryException, InterruptedException {
    return switch (query) {
      case OperatorQuery operatorQuery ->
          vectorOrOperatorQuery(
              query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags, snapshots);
      case VectorSearchQuery vectorSearchQuery ->
          vectorOrOperatorQuery(
              query,
              queryCursorOptions,
              batchSizeStrategy,
              QueryOptimizationFlags.DEFAULT_OPTIONS,
              snapshots);
      case CollectorQuery collectorQuery ->
          collectorQuery(
              collectorQuery,
              queryCursorOptions,
              batchSizeStrategy,
              queryOptimizationFlags,
              snapshots);
    };
  }

  private SearchProducerAndMetaResults vectorOrOperatorQuery(
      Query query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<List<QuerySnapshot>> snapshots)
      throws IOException, InvalidQueryException, InterruptedException {
    Check.checkState(
        query instanceof VectorSearchQuery || query instanceof OperatorQuery,
        "query here must be a vector or operator query");
    List<LuceneSearchBatchProducer> searchBatchProducers =
        java.util.Collections.synchronizedList(new ArrayList<>(this.readers.size()));
    List<BatchProducer> extraBatchProducersToClose =
        java.util.Collections.synchronizedList(new ArrayList<>(this.readers.size()));
    List<MetaResults> metaResultsList =
        java.util.Collections.synchronizedList(new ArrayList<>(this.readers.size()));

    try {
      executeOnAllPartitions(
          query,
          i ->
              executeVectorOrOperatorQueryOnPartition(
                  i,
                  query,
                  queryCursorOptions,
                  batchSizeStrategy,
                  queryOptimizationFlags,
                  searchBatchProducers,
                  extraBatchProducersToClose,
                  metaResultsList,
                  snapshots),
          snapshots.isPresent());
    } catch (IOException
        | InvalidQueryException
        | InterruptedException
        | RuntimeException
        | Error e) {
      IOUtils.closeWhileHandlingException(searchBatchProducers);
      IOUtils.closeWhileHandlingException(extraBatchProducersToClose);
      throw e;
    }
    var searchMergingBatchProducer =
        searchBatchProducers.isEmpty()
            ? new EmptySearchBatchProducer()
            : new SearchMergingBatchProducer(searchBatchProducers, vectorLimit(query));
    BatchProducer searchBatchProducer =
        wrapWithAdditionalClosers(searchMergingBatchProducer, extraBatchProducersToClose);
    // Vector search query or operator query doesn't have facet at all.
    return new SearchProducerAndMetaResults(
        searchBatchProducer, MetaResults.mergeCountResult(metaResultsList));
  }

  // A metadata-only deep search returns an empty producer owning the partition searcher.
  private static boolean isDeepOperator(Query query) {
    return query instanceof OperatorQuery operator
        && operator.operator()
            instanceof com.xgen.mongot.index.query.operators.VectorSearchOperator vector
        && vector.criteria().isUnboundedStream();
  }

  private static long vectorLimit(Query query) {
    var criteria =
        query instanceof VectorSearchQuery vector
            ? vector.criteria()
            : query instanceof OperatorQuery operator
                    && operator.operator()
                        instanceof com.xgen.mongot.index.query.operators.VectorSearchOperator vector
                ? vector.criteria()
                : null;
    return criteria
                instanceof
                com.xgen.mongot.index.query.operators.ApproximateVectorSearchCriteria approx
            && approx.streaming().isPresent()
            && !approx.isUnboundedStream()
        ? approx.limit()
        : Long.MAX_VALUE;
  }

  private SearchProducerAndMetaResults collectorQuery(
      CollectorQuery query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<List<QuerySnapshot>> snapshots)
      throws IOException, InvalidQueryException, InterruptedException {
    // If the query is a collector search query with string facet, we have to issue an
    // intermediateQuery() to get _all_ instead of top string facet buckets.
    SearchProducerAndMetaProducer result =
        intermediateQueryWithSnapshots(
            query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags, snapshots);
    try {
      MetaResults metaResults =
          switch (result.metaBatchProducer) {
            case FacetMergingBatchProducer facetMergingBatchProducer ->
                facetMergingBatchProducer.getMetaResultsAndClose(query.count().type());
            case AggregationIntermediateBatchProducer aggregationBatchProducer ->
                aggregationBatchProducer.getMetaResultsAndClose(query.count().type());
            default ->
                throw new IllegalStateException(
                    "metaProducer from intermediateQuery() must be a FacetMergingBatchProducer or"
                        + " an AggregationIntermediateBatchProducer.");
          };
      return new SearchProducerAndMetaResults(result.searchBatchProducer, metaResults);
    } catch (RuntimeException | Error e) {
      // Ownership has left the snapshots, but no cursor owns these producers until we return.
      IOUtils.closeWhileHandlingException(result.searchBatchProducer, result.metaBatchProducer);
      throw e;
    }
  }

  @Override
  public SearchProducerAndMetaProducer intermediateQuery(
      SearchQuery query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InvalidQueryException, InterruptedException {
    if (containsMoreLikeThis(LuceneSearchIndexReader.getOperator(query))) {
      try (var snapshot = acquireMltSnapshot(query.concurrent())) {
        return snapshot.intermediateQuery(
            query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags);
      }
    }
    return intermediateQueryWithSnapshots(
        query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags, Optional.empty());
  }

  private SearchProducerAndMetaProducer intermediateQueryWithSnapshots(
      SearchQuery query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<List<QuerySnapshot>> snapshots)
      throws IOException, InvalidQueryException, InterruptedException {
    List<LuceneSearchBatchProducer> searchBatchProducers =
        java.util.Collections.synchronizedList(new ArrayList<>(this.readers.size()));
    List<BatchProducer> extraBatchProducersToClose =
        java.util.Collections.synchronizedList(new ArrayList<>(this.readers.size()));
    List<LuceneFacetCollectorMetaBatchProducer> facetBatchProducers =
        java.util.Collections.synchronizedList(new ArrayList<>(this.readers.size()));
    List<CountMetaBatchProducer> countBatchProducers =
        java.util.Collections.synchronizedList(new ArrayList<>(this.readers.size()));
    List<AggregationIntermediateBatchProducer> aggregationBatchProducers =
        java.util.Collections.synchronizedList(new ArrayList<>(this.readers.size()));

    QueryOptimizationFlags partitionFlags;
    if (query instanceof CollectorQuery collector && collector.hasFacetExclusions()) {
      var gated =
          new QueryOptimizationFlags(
              queryOptimizationFlags.omitSearchDocumentResults(),
              Optional.of(
                  this.dynamicFeatureFlagRegistry.snapshotClusterInvariant(
                      DynamicFeatureFlags.DRILL_SIDEWAYS_FACETING)));
      partitionFlags = query.computedFields().isPresent() ? gated.forFacetOpening() : gated;
    } else {
      partitionFlags = queryOptimizationFlags;
    }
    try {
      executeOnAllPartitions(
          query,
          i ->
              executeIntermediateQueryOnPartition(
                  i,
                  query,
                  queryCursorOptions,
                  batchSizeStrategy,
                  partitionFlags,
                  searchBatchProducers,
                  extraBatchProducersToClose,
                  facetBatchProducers,
                  countBatchProducers,
                  aggregationBatchProducers,
                  snapshots),
          snapshots.isPresent());
      var searchMergingBatchProducer =
          searchBatchProducers.isEmpty()
              ? new EmptySearchBatchProducer()
              : new SearchMergingBatchProducer(searchBatchProducers);
      BatchProducer searchBatchProducer =
          wrapWithAdditionalClosers(searchMergingBatchProducer, extraBatchProducersToClose);
      BatchProducer mergedMetaProducer;
      if (!facetBatchProducers.isEmpty()) {
        mergedMetaProducer = FacetMergingBatchProducer.create(facetBatchProducers);
      } else if (!aggregationBatchProducers.isEmpty()) {
        // Sequential fold after the concurrent per-partition fan-out above has joined: the merge
        // (like AggregationResultBuilder) is not thread-safe, so partitions must not fold directly.
        mergedMetaProducer =
            AggregationIntermediateBatchProducer.merge(
                aggregationBatchProducers,
                this.readers.get(0).getSearchAggregationMetricsReporter());
      } else if (!countBatchProducers.isEmpty()) {
        mergedMetaProducer = new CountMergingBatchProducer(countBatchProducers);
      } else {
        return Check.unreachable(
            "Either facetBatchProducers, aggregationBatchProducers or countBatchProducers must be"
                + " non-empty");
      }
      return new SearchProducerAndMetaProducer(searchBatchProducer, mergedMetaProducer);
    } catch (IOException
        | InvalidQueryException
        | InterruptedException
        | RuntimeException
        | Error e) {
      IOUtils.closeWhileHandlingException(searchBatchProducers);
      IOUtils.closeWhileHandlingException(extraBatchProducersToClose);
      IOUtils.closeWhileHandlingException(facetBatchProducers);
      IOUtils.closeWhileHandlingException(countBatchProducers);
      IOUtils.closeWhileHandlingException(aggregationBatchProducers);
      throw e;
    }
  }

  @Override
  public QuerySnapshot acquireQuerySnapshot(boolean concurrent)
      throws IOException, ReaderClosedException {
    List<QuerySnapshot> snapshots = new ArrayList<>();
    try {
      for (int i = 0; i < this.readers.size(); i++) {
        // Searchers capture their profiler at acquisition, before the pinned query executes.
        try (var ignored = Explain.maybeEnterIndexPartitionQueryContext(i)) {
          snapshots.add(this.readers.get(i).acquireQuerySnapshot(concurrent));
        }
      }
      return new PinnedQuerySnapshot(List.copyOf(snapshots));
    } catch (IOException | ReaderClosedException | RuntimeException | Error e) {
      IOUtils.closeWhileHandlingException(snapshots);
      throw e;
    }
  }

  private QuerySnapshot acquireMltSnapshot(boolean concurrent) throws IOException {
    try {
      return acquireQuerySnapshot(concurrent);
    } catch (ReaderClosedException e) {
      throw new IOException("Cannot pin index partitions for moreLikeThis", e);
    }
  }

  private static boolean containsMoreLikeThis(Operator operator) {
    return switch (operator) {
      case MoreLikeThisOperator ignored -> true;
      case CompoundOperator compound ->
          compound.getOperators().anyMatch(MultiLuceneSearchIndexReader::containsMoreLikeThis);
      case HasRootOperator root -> containsMoreLikeThis(root.operator());
      case HasAncestorOperator ancestor -> containsMoreLikeThis(ancestor.operator());
      case EmbeddedDocumentOperator embedded -> containsMoreLikeThis(embedded.operator());
      case KnnBetaOperator knn ->
          knn.filter().stream().anyMatch(MultiLuceneSearchIndexReader::containsMoreLikeThis);
      case VectorSearchOperator vector ->
          Stream.concat(
                  vector.criteria().filter().stream(), vector.criteria().parentFilter().stream())
              .filter(OperatorFilter.class::isInstance)
              .map(OperatorFilter.class::cast)
              .map(OperatorFilter::operator)
              .anyMatch(MultiLuceneSearchIndexReader::containsMoreLikeThis);
      default -> false;
    };
  }

  private final class PinnedQuerySnapshot implements QuerySnapshot {
    private final List<QuerySnapshot> snapshots;

    private PinnedQuerySnapshot(List<QuerySnapshot> snapshots) {
      this.snapshots = snapshots;
    }

    @Override
    public int partitions() {
      return this.snapshots.size();
    }

    @Override
    public void setCancellationCheck(Runnable check) {
      this.snapshots.forEach(snapshot -> snapshot.setCancellationCheck(check));
    }

    @Override
    public void disableQueryCache() {
      this.snapshots.forEach(QuerySnapshot::disableQueryCache);
    }

    @Override
    public void validateComputedJoinKeys(SearchQuery query, List<FieldPath> paths)
        throws InvalidQueryException {
      this.snapshots.getFirst().validateComputedJoinKeys(query, paths);
    }

    @Override
    public List<JoinField> joinFields(FieldPath path) throws InvalidQueryException {
      return this.snapshots.getFirst().joinFields(path);
    }

    @Override
    public Optional<List<OrdinalJoinPartition>> ordinalJoinPartitions() {
      List<OrdinalJoinPartition> partitions = new ArrayList<>();
      for (var snapshot : this.snapshots) {
        var views = snapshot.ordinalJoinPartitions();
        if (views.isEmpty()) {
          return Optional.empty();
        }
        partitions.addAll(views.get());
      }
      return Optional.of(List.copyOf(partitions));
    }

    @Override
    public void collectKeys(
        Operator operator,
        FieldPath path,
        JoinField.Type type,
        Consumer<BytesRef> keys,
        Runnable checkWork)
        throws IOException, InvalidQueryException {
      try (var ignored = installTermSelection(containsMoreLikeThis(operator));
          var cancellation = QueryCancellation.openScope(checkWork)) {
        for (var snapshot : this.snapshots) {
          snapshot.collectKeys(operator, path, type, keys, checkWork);
        }
      }
    }

    @Override
    public SearchProducerAndMetaResults query(
        Query query,
        QueryCursorOptions options,
        BatchSizeStrategy strategy,
        QueryOptimizationFlags flags)
        throws IOException, InvalidQueryException, InterruptedException {
      try (var ignored =
          installTermSelection(
              query instanceof SearchQuery search
                  && containsMoreLikeThis(LuceneSearchIndexReader.getOperator(search)))) {
        return queryWithSnapshots(query, options, strategy, flags, Optional.of(this.snapshots));
      }
    }

    @Override
    public SearchProducerAndMetaProducer intermediateQuery(
        SearchQuery query,
        QueryCursorOptions options,
        BatchSizeStrategy strategy,
        QueryOptimizationFlags flags)
        throws IOException, InvalidQueryException, InterruptedException {
      try (var ignored =
          installTermSelection(containsMoreLikeThis(LuceneSearchIndexReader.getOperator(query)))) {
        return intermediateQueryWithSnapshots(
            query, options, strategy, flags, Optional.of(this.snapshots));
      }
    }

    private Scope installTermSelection(boolean needed) {
      if (!needed) {
        return () -> {};
      }
      var partitions =
          this.snapshots.stream()
              .map(LuceneSearchIndexReader.PinnedQuerySnapshot.class::cast)
              .toList();
      var readers =
          partitions.stream()
              .map(LuceneSearchIndexReader.PinnedQuerySnapshot::indexReader)
              .toList();
      var selection = new TermSelection(readers);
      partitions.forEach(partition -> partition.setTermSelection(Optional.of(selection)));
      return () -> partitions.forEach(partition -> partition.setTermSelection(Optional.empty()));
    }

    @Override
    public void close() throws IOException {
      IOUtils.close(this.snapshots);
    }
  }

  @Override
  public long getNumEmbeddedRootDocuments() throws IOException, ReaderClosedException {
    @Var long sum = 0;
    for (var reader : this.readers) {
      sum += reader.getNumEmbeddedRootDocuments();
    }
    return sum;
  }

  @Override
  public List<FieldInfos> getFieldInfos() throws IOException, ReaderClosedException {
    List<FieldInfos> fieldInfos = new ArrayList<>();
    for (var reader : this.readers) {
      fieldInfos.addAll(reader.getFieldInfos());
    }

    return fieldInfos;
  }

  @Override
  public com.xgen.mongot.index.statistics.LuceneStatisticsSnapshot acquireStatisticsSnapshot()
      throws IOException, ReaderClosedException {
    var snapshots =
        new java.util.ArrayList<com.xgen.mongot.index.statistics.LuceneStatisticsSnapshot>();
    try {
      for (var reader : this.readers) {
        snapshots.add(reader.acquireStatisticsSnapshot());
      }
      return com.xgen.mongot.index.statistics.LuceneStatisticsSnapshot.combine(snapshots);
    } catch (IOException | ReaderClosedException | RuntimeException | Error e) {
      IOUtils.closeWhileHandlingException(snapshots);
      throw e;
    }
  }

  @Override
  public void refresh() throws IOException, ReaderClosedException {
    for (var reader : this.readers) {
      reader.refresh();
    }
  }

  @Override
  public void open() {
    for (var reader : this.readers) {
      reader.open();
    }
  }

  @Override
  public void close() {
    for (var reader : this.readers) {
      reader.close();
    }
  }

  @VisibleForTesting
  int numUnderlyingReaders() {
    return this.readers.size();
  }

  /**
   * Returns the maximum cardinality across all cached stringFacet fields across all underlying
   * index partitions.
   *
   * @return the maximum cardinality across all partitions
   */
  public int getMaxStringFacetCardinality() {
    return this.readers.stream()
        .mapToInt(LuceneSearchIndexReader::getMaxStringFacetCardinality)
        .max()
        .orElse(0);
  }

  /**
   * Summed across partitions: each partition reader holds its own token-facets cache and is
   * acquired once.
   */
  @Override
  public TokenFacetsStateCache.Snapshot getTokenFacetsStateCacheSnapshot() {
    return this.readers.stream()
        .map(LuceneSearchIndexReader::getTokenFacetsStateCacheSnapshot)
        .reduce(TokenFacetsStateCache.Snapshot.EMPTY, TokenFacetsStateCache.Snapshot::plus);
  }

  /**
   * The merge path retains only {@link LuceneSearchBatchProducer} instances, so any other producer
   * types (e.g., {@link EmptySearchBatchProducer}) must be tracked separately to ensure they are
   * properly closed.
   */
  private void collectSearchBatchProducer(
      BatchProducer producer,
      List<LuceneSearchBatchProducer> searchBatchProducers,
      List<BatchProducer> extraBatchProducersToClose,
      boolean retainEmptyProducer) {
    Objects.requireNonNull(producer, "producer");
    BatchProducer unwrapped =
        producer instanceof MeteredBatchProducer metered ? metered.unwrap() : producer;
    if (unwrapped instanceof LuceneSearchBatchProducer luceneSearchBatchProducer) {
      searchBatchProducers.add(luceneSearchBatchProducer);
    } else if (this.shouldCollectMultiPartitionEmptyBatchProducer || retainEmptyProducer) {
      extraBatchProducersToClose.add(producer);
    }
  }

  // Wrap batch producer in ClosingBatchProducer, which records descendants of the BatchProducers
  // of itself so that all its descendants will be closed when itself is closed.
  private static BatchProducer wrapWithAdditionalClosers(
      BatchProducer primary, List<BatchProducer> extraBatchProducersToClose) {
    if (extraBatchProducersToClose.isEmpty()) {
      return primary;
    }
    return new ClosingBatchProducer(primary, extraBatchProducersToClose);
  }

  private static final class ClosingBatchProducer implements BatchProducer {
    private final BatchProducer primary;
    private final List<BatchProducer> extraBatchProducersToClose;

    private ClosingBatchProducer(
        BatchProducer primary, List<BatchProducer> extraBatchProducersToClose) {
      this.primary = primary;
      this.extraBatchProducersToClose = List.copyOf(extraBatchProducersToClose);
    }

    @Override
    public void checkDeadline() {
      this.primary.checkDeadline();
    }

    @Override
    public void execute(Bytes sizeLimit, BatchCursorOptions queryCursorOptions) throws IOException {
      this.primary.execute(sizeLimit, queryCursorOptions);
    }

    @Override
    public BsonArray getNextBatch(Bytes sizeLimit) throws IOException {
      return this.primary.getNextBatch(sizeLimit);
    }

    @Override
    public boolean isExhausted() {
      return this.primary.isExhausted();
    }

    @Override
    public void close() throws IOException {
      @Var IOException first = null;
      try {
        this.primary.close();
      } catch (IOException e) {
        first = e;
      }
      for (var producer : this.extraBatchProducersToClose) {
        try {
          producer.close();
        } catch (IOException e) {
          if (first == null) {
            first = e;
          } else {
            first.addSuppressed(e);
          }
        }
      }
      if (first != null) {
        throw first;
      }
    }
  }

  @FunctionalInterface
  private interface PartitionExecutor {
    void execute(int partitionIndex)
        throws IOException, InvalidQueryException, InterruptedException;
  }

  private void executeOnAllPartitions(
      Query query, PartitionExecutor partitionExecutor, boolean pinned)
      throws IOException, InvalidQueryException, InterruptedException {
    if (query.concurrent() && this.concurrentSearchExecutor.isPresent()) {
      Context parentContext = Context.current();
      var checkCancellation = QueryCancellation.capture();
      Queue<Exception> exceptions = new ConcurrentLinkedQueue<>();
      List<Callable<Void>> tasks =
          IntStream.range(0, this.readers.size())
              .<Callable<Void>>mapToObj(
                  i ->
                      () -> {
                        try (Scope ignored = parentContext.makeCurrent();
                            var cancellation = QueryCancellation.openScope(checkCancellation)) {
                          partitionExecutor.execute(i);
                        } catch (Exception e) {
                          exceptions.add(e);
                        }
                        return null;
                      })
              .toList();
      try (var taskGroup = new DrainingExecutor(this.concurrentSearchExecutor.get())) {
        new TaskExecutor(taskGroup).invokeAll(tasks);
      } catch (ThreadInterruptedException e) {
        Thread.currentThread().interrupt();
        throw e;
      }
      if (!exceptions.isEmpty()) {
        Exception first = exceptions.poll();
        while (!exceptions.isEmpty()) {
          first.addSuppressed(exceptions.poll());
        }
        rethrowException(first, pinned);
      }
    } else {
      for (int i = 0; i < this.readers.size(); i++) {
        partitionExecutor.execute(i);
      }
    }
  }

  private void executeVectorOrOperatorQueryOnPartition(
      int i,
      Query query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags,
      List<LuceneSearchBatchProducer> searchBatchProducers,
      List<BatchProducer> extraBatchProducersToClose,
      List<MetaResults> metaResultsList,
      Optional<List<QuerySnapshot>> snapshots)
      throws IOException, InvalidQueryException, InterruptedException {
    try (var indexPartitionResourceManager = Explain.maybeEnterIndexPartitionQueryContext(i)) {
      var result =
          snapshots.isPresent()
              ? snapshots
                  .get()
                  .get(i)
                  .query(query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags)
              : this.readers
                  .get(i)
                  .query(query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags);

      collectSearchBatchProducer(
          result.searchBatchProducer,
          searchBatchProducers,
          extraBatchProducersToClose,
          snapshots.isPresent() || isDeepOperator(query));

      metaResultsList.add(result.metaResults);
    }
  }

  private void executeIntermediateQueryOnPartition(
      int i,
      SearchQuery query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags,
      List<LuceneSearchBatchProducer> searchBatchProducers,
      List<BatchProducer> extraBatchProducersToClose,
      List<LuceneFacetCollectorMetaBatchProducer> facetBatchProducers,
      List<CountMetaBatchProducer> countBatchProducers,
      List<AggregationIntermediateBatchProducer> aggregationBatchProducers,
      Optional<List<QuerySnapshot>> snapshots)
      throws IOException, InvalidQueryException, InterruptedException {
    try (var indexPartitionResourceManager = Explain.maybeEnterIndexPartitionQueryContext(i)) {
      var reader = this.readers.get(i);

      var result =
          snapshots.isPresent()
              ? snapshots
                  .get()
                  .get(i)
                  .intermediateQuery(
                      query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags)
              : reader.intermediateQuery(
                  query, queryCursorOptions, batchSizeStrategy, queryOptimizationFlags);
      collectSearchBatchProducer(
          result.searchBatchProducer,
          searchBatchProducers,
          extraBatchProducersToClose,
          snapshots.isPresent() || isDeepOperator(query));
      if (result.metaBatchProducer
          instanceof LuceneFacetCollectorMetaBatchProducer facetMetaBatchProducer) {
        facetBatchProducers.add(facetMetaBatchProducer);
      } else if (result.metaBatchProducer
          instanceof CountMetaBatchProducer countMetaBatchProducer) {
        countBatchProducers.add(countMetaBatchProducer);
      } else if (result.metaBatchProducer
          instanceof AggregationIntermediateBatchProducer aggregationBatchProducer) {
        aggregationBatchProducers.add(aggregationBatchProducer);
      } else {
        throw new IllegalStateException(
            String.format(
                "Cannot handle result.metaBatchProducer's type %s",
                result.metaBatchProducer.getClass()));
      }
    }
  }

  private static void rethrowException(Exception e, boolean pinned)
      throws IOException, InvalidQueryException, InterruptedException {
    switch (e) {
      case IOException ioException -> throw ioException;
      case InvalidQueryException invalidQueryException -> throw invalidQueryException;
      case InterruptedException interruptedException -> throw interruptedException;
      // Command handlers distinguish analyzer limits and cancellation from internal failures.
      case QueryCancellation.OwnerClosedException closed -> throw closed;
      case RegexInterruptedException interrupted -> throw interrupted;
      case ComputedFields.EvaluationException computed -> throw computed;
      case DeadlineExceededException deadline -> throw deadline;
      case RegexLimitExceededException regexLimitExceededException ->
          throw regexLimitExceededException;
      case RuntimeException runtimeException when pinned -> throw runtimeException;
      default -> throw new RuntimeException(e);
    }
  }
}
