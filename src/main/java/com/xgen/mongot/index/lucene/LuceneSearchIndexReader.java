package com.xgen.mongot.index.lucene;

import static com.xgen.mongot.util.Check.checkState;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.flogger.FluentLogger;
import com.google.errorprone.annotations.Var;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.xgen.mongot.cursor.batch.BatchSizeStrategy;
import com.xgen.mongot.cursor.batch.QueryCursorOptions;
import com.xgen.mongot.featureflag.Feature;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.BatchProducer;
import com.xgen.mongot.index.CountMetaBatchProducer;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.MeteredBatchProducer;
import com.xgen.mongot.index.ReaderClosedException;
import com.xgen.mongot.index.SearchAggregationMetricsReporter;
import com.xgen.mongot.index.SearchIndexReader;
import com.xgen.mongot.index.SearchResult;
import com.xgen.mongot.index.VectorSearchResult;
import com.xgen.mongot.index.analyzer.AnalyzerRegistry;
import com.xgen.mongot.index.definition.SearchFieldDefinitionResolver;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.lucene.GenericDrillSidewaysFactory.FacetQuery;
import com.xgen.mongot.index.lucene.LuceneAggregationSearchManager.AggregationQueryInfo;
import com.xgen.mongot.index.lucene.LuceneFacetCollectorSearchManager.FacetCollectorQueryInfo;
import com.xgen.mongot.index.lucene.LuceneSearchManager.QueryInfo;
import com.xgen.mongot.index.lucene.config.LuceneConfig;
import com.xgen.mongot.index.lucene.explain.explainers.FacetFeatureExplainer;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.facet.TokenFacetsStateCache;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.field.FieldValue;
import com.xgen.mongot.index.lucene.quantization.BinaryQuantizedVectorRescorer;
import com.xgen.mongot.index.lucene.query.ComputedBinding;
import com.xgen.mongot.index.lucene.query.LuceneSearchQueryFactoryDistributor;
import com.xgen.mongot.index.lucene.query.MoreLikeThisQueryFactory.TermSelection;
import com.xgen.mongot.index.lucene.query.pushdown.project.ProjectFactory;
import com.xgen.mongot.index.lucene.query.pushdown.project.ProjectSpec;
import com.xgen.mongot.index.lucene.query.sort.IndexSortUtils;
import com.xgen.mongot.index.lucene.query.util.DisableBulkScorerQuery;
import com.xgen.mongot.index.lucene.searcher.LuceneIndexSearcher;
import com.xgen.mongot.index.lucene.searcher.LuceneSearcherManager;
import com.xgen.mongot.index.lucene.sort.LuceneIndexSortFactory;
import com.xgen.mongot.index.query.CollectorQuery;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.MaterializedVectorSearchQuery;
import com.xgen.mongot.index.query.OperatorQuery;
import com.xgen.mongot.index.query.Pagination;
import com.xgen.mongot.index.query.Query;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.index.query.ReturnScope;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.aggregation.ShardMergeAliasPlan;
import com.xgen.mongot.index.query.collectors.AggregationCollector;
import com.xgen.mongot.index.query.collectors.AggregationFacetDefinition;
import com.xgen.mongot.index.query.collectors.AggregationValidator;
import com.xgen.mongot.index.query.collectors.Collector;
import com.xgen.mongot.index.query.collectors.DrillSidewaysInfoBuilder;
import com.xgen.mongot.index.query.collectors.DrillSidewaysInfoBuilder.DrillSidewaysInfo.QueryOptimizationStatus;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.index.query.collectors.FacetDefinition;
import com.xgen.mongot.index.query.counts.Count;
import com.xgen.mongot.index.query.operators.AllDocumentsOperator;
import com.xgen.mongot.index.query.operators.CompoundOperator;
import com.xgen.mongot.index.query.operators.JoinField;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.sort.SequenceToken;
import com.xgen.mongot.index.query.sort.SortSpec;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.index.synonym.SynonymRegistry;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.CheckedStream;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.mongot.util.bson.Vector;
import com.xgen.mongot.util.concurrent.LockGuard;
import com.xgen.mongot.util.concurrent.NamedExecutorService;
import java.io.IOException;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.facet.DrillSideways.DrillSidewaysResult;
import org.apache.lucene.facet.FacetsCollector;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.internal.hppc.LongHashSet;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.SimpleCollector;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.bson.BsonDocument;
import org.bson.BsonString;

/** This class reads from a single Lucene index. */
@SuppressWarnings("GuardedBy") // Uses LockGuard instead
public class LuceneSearchIndexReader implements SearchIndexReader {
  private static final FluentLogger FLOGGER = FluentLogger.forEnclosingClass();

  private final DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry;

  private final LuceneSearchQueryFactoryDistributor queryFactory;

  /**
   * These exclusive/shared locks allow for many different threads to use the LuceneIndexReader
   * concurrently (locking in the shared mode), but locks out all other threads if a thread is
   * close()-ing the LuceneIndexReader.
   *
   * <p>This enables good performance during the common case (i.e. LuceneIndexReader is open, many
   * threads accessing it), while preventing race conditions while shutting down (e.g. returning
   * from close() (and subsequently having the SearcherManager closed) while query() is being run on
   * a different thread, resulting in query() trying to use a closed SearcherManager.
   */
  private final ReentrantReadWriteLock.WriteLock shutdownExclusiveLock;

  private final ReentrantReadWriteLock.ReadLock shutdownSharedLock;

  private final SearchIndexDefinition indexDefinition;

  /**
   * In order to do anything with either SearcherManager, you must acquire the shutdownSharedLock to
   * ensure that the LuceneIndexReader (and subsequently the SearcherManager) will not be closed()
   * while processing.
   */
  @GuardedBy("shutdownSharedLock")
  private final LuceneSearcherManager searcherManager;

  private final LuceneHighlighterContext highlighterContext;

  private final LuceneFacetContext facetContext;

  private final Optional<NamedExecutorService> concurrentSearchExecutor;

  private final LuceneMetaResultsBuilder metaResultsBuilder;

  /**
   * In order to read closed's value you must acquire at least the shutdownSharedLock.
   *
   * <p>In order to flip closed's value you must acquire the shutdownExclusiveLock.
   *
   * <p>Note that @GuardedBy is not capable of expressing something being guarded by either of two
   * locks, so we do not annotate this variable.
   */
  private boolean closed;

  private final IndexMetricsUpdater.QueryingMetricsUpdater queryingMetricsUpdater;

  private final LuceneSearchManagerFactory luceneSearchManagerFactory;

  private final int indexPartitionId;
  private final FeatureFlags featureFlags;

  /**
   * Plan-time cap on a search aggregation query's estimated total bucket count.
   * LuceneConfig.DEFAULT_AGGREGATION_MAX_BUCKETS is used if not configured.
   */
  private final int aggregationMaxBuckets;

  private LuceneSearchIndexReader(
      SearchIndexDefinition indexDefinition,
      LuceneSearchQueryFactoryDistributor queryFactory,
      LuceneSearcherManager searcherManager,
      LuceneHighlighterContext highlighterContext,
      LuceneFacetContext facetContext,
      IndexMetricsUpdater.QueryingMetricsUpdater queryingMetricsUpdater,
      LuceneSearchManagerFactory luceneSearchManagerFactory,
      Optional<NamedExecutorService> concurrentSearchExecutor,
      Optional<Integer> aggregationMaxBuckets,
      int indexPartitionId,
      FeatureFlags featureFlags,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry) {
    this.indexDefinition = indexDefinition;
    this.queryFactory = queryFactory;
    this.searcherManager = searcherManager;
    this.highlighterContext = highlighterContext;
    this.facetContext = facetContext;
    this.queryingMetricsUpdater = queryingMetricsUpdater;
    this.luceneSearchManagerFactory = luceneSearchManagerFactory;
    this.concurrentSearchExecutor = concurrentSearchExecutor;
    this.metaResultsBuilder =
        new LuceneMetaResultsBuilder(facetContext, concurrentSearchExecutor, queryFactory);
    this.indexPartitionId = indexPartitionId;
    this.featureFlags = featureFlags;
    this.dynamicFeatureFlagRegistry = dynamicFeatureFlagRegistry;
    this.aggregationMaxBuckets =
        aggregationMaxBuckets.orElse(LuceneConfig.DEFAULT_AGGREGATION_MAX_BUCKETS);

    ReentrantReadWriteLock shutdownLock = new ReentrantReadWriteLock(true);
    this.shutdownExclusiveLock = shutdownLock.writeLock();
    this.shutdownSharedLock = shutdownLock.readLock();

    this.closed = false;
  }

  @VisibleForTesting
  static LuceneSearchIndexReader create(
      LuceneSearchQueryFactoryDistributor queryFactory,
      LuceneSearcherManager searcherManager,
      SearchIndexDefinition indexDefinition,
      LuceneHighlighterContext highlighterContext,
      LuceneFacetContext facetContext,
      IndexMetricsUpdater.QueryingMetricsUpdater queryingMetricsUpdater,
      LuceneSearchManagerFactory luceneSearchManagerFactory,
      Optional<NamedExecutorService> concurrentSearchExecutor,
      Optional<Integer> aggregationMaxBuckets,
      int indexPartitionId,
      FeatureFlags featureFlags,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry) {

    return new LuceneSearchIndexReader(
        indexDefinition,
        queryFactory,
        searcherManager,
        highlighterContext,
        facetContext,
        queryingMetricsUpdater,
        luceneSearchManagerFactory,
        concurrentSearchExecutor,
        aggregationMaxBuckets,
        indexPartitionId,
        featureFlags,
        dynamicFeatureFlagRegistry);
  }

  static LuceneSearchIndexReader create(
      LuceneSearcherManager searcherManager,
      SearchFieldDefinitionResolver fieldDefinitionResolver,
      AnalyzerRegistry analyzerRegistry,
      SynonymRegistry synonymRegistry,
      Analyzer indexAnalyzer,
      IndexMetricsUpdater.QueryingMetricsUpdater queryingMetricsUpdater,
      Optional<NamedExecutorService> concurrentSearchExecutor,
      Optional<NamedExecutorService> concurrentVectorRescoringExecutor,
      boolean enableTextOperatorNewSynonymsSyntax,
      Optional<Integer> aggregationMaxBuckets,
      int indexPartitionId,
      FeatureFlags featureFlags,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry) {
    var indexDefinition = fieldDefinitionResolver.indexDefinition;
    LuceneSearchQueryFactoryDistributor queryFactory =
        LuceneSearchQueryFactoryDistributor.create(
            fieldDefinitionResolver,
            analyzerRegistry,
            synonymRegistry,
            queryingMetricsUpdater,
            enableTextOperatorNewSynonymsSyntax,
            featureFlags,
            dynamicFeatureFlagRegistry);

    LuceneHighlighterContext highlighterContext =
        new LuceneHighlighterContext(fieldDefinitionResolver, indexAnalyzer);
    LuceneFacetContext facetContext =
        new LuceneFacetContext(fieldDefinitionResolver, fieldDefinitionResolver.indexCapabilities);
    return create(
        queryFactory,
        searcherManager,
        indexDefinition,
        highlighterContext,
        facetContext,
        queryingMetricsUpdater,
        new LuceneSearchManagerFactory(
            fieldDefinitionResolver,
            new BinaryQuantizedVectorRescorer(concurrentVectorRescoringExecutor),
            queryingMetricsUpdater),
        concurrentSearchExecutor,
        aggregationMaxBuckets,
        indexPartitionId,
        featureFlags,
        dynamicFeatureFlagRegistry);
  }

  SearchAggregationMetricsReporter getSearchAggregationMetricsReporter() {
    return this.queryingMetricsUpdater.getSearchAggregationMetricsReporter();
  }

  @Override
  public void collectDocumentIds(
      BsonDocument predicate, boolean vector, boolean all, Consumer<byte[]> ids, Runnable check)
      throws IOException, ReaderClosedException, InvalidQueryException {
    collectDocumentIds(predicate, vector, all, () -> ids::accept, check, Optional.empty());
  }

  @Override
  public long collectDocumentIds(
      BsonDocument predicate,
      boolean vector,
      boolean all,
      Supplier<DocumentIdConsumer> consumers,
      Runnable check)
      throws IOException, ReaderClosedException, InvalidQueryException {
    return collectDocumentIds(
        predicate, vector, all, consumers, check, this.concurrentSearchExecutor);
  }

  private long collectDocumentIds(
      BsonDocument predicate,
      boolean vector,
      boolean all,
      Supplier<DocumentIdConsumer> consumers,
      Runnable check,
      Optional<NamedExecutorService> executor)
      throws IOException, ReaderClosedException, InvalidQueryException {
    if (!all && vector) {
      throw new IllegalArgumentException("Predicate type does not match reader");
    }
    check.run();
    refresh();
    check.run();
    try (var ignored = LockGuard.with(this.shutdownSharedLock)) {
      ensureOpen("collectDocumentIds");
      try (var reference = createSearcherReference(false)) {
        var searcher = reference.getIndexSearcher();
        searcher.setQueryCache(null);
        searcher.setTimeout(
            () -> {
              check.run();
              return false;
            });
        @Var
        org.apache.lucene.search.Query query = new org.apache.lucene.search.MatchAllDocsQuery();
        if (!all) {
          Operator operator;
          try (var parser =
              com.xgen.mongot.util.bson.parser.BsonDocumentParser.fromRoot(predicate).build()) {
            operator = Operator.exactlyOneFromBson(parser);
          } catch (com.xgen.mongot.util.bson.parser.BsonParseException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
          }
          query =
              this.queryFactory.createQuery(
                  operator,
                  searcher.getIndexReader(),
                  Optional.empty(),
                  QueryOptimizationFlags.DEFAULT_OPTIONS);
        }
        var roots =
            this.queryFactory.createQuery(
                AllDocumentsOperator.INSTANCE,
                searcher.getIndexReader(),
                Optional.empty(),
                QueryOptimizationFlags.DEFAULT_OPTIONS);
        var selected =
            new org.apache.lucene.search.BooleanQuery.Builder()
                .add(query, BooleanClause.Occur.FILTER)
                .add(roots, BooleanClause.Occur.FILTER)
                .build();
        return LuceneDocumentIdCollector.collect(searcher, selected, consumers, check, executor);
      }
    }
  }

  @Override
  public QuerySnapshot acquireQuerySnapshot(boolean concurrent)
      throws IOException, ReaderClosedException {
    try (var ignored = LockGuard.with(this.shutdownSharedLock)) {
      ensureOpen("acquireQuerySnapshot");
      return new PinnedQuerySnapshot(createSearcherReference(concurrent));
    }
  }

  final class PinnedQuerySnapshot implements QuerySnapshot {
    private final LuceneIndexSearcherReference reference;
    private boolean transferred;
    private boolean closed;
    private volatile Runnable cancellationCheck = () -> {};

    private PinnedQuerySnapshot(LuceneIndexSearcherReference reference) {
      this.reference = reference;
      this.reference
          .getIndexSearcher()
          .setTimeout(
              () -> {
                this.cancellationCheck.run();
                return false;
              });
    }

    org.apache.lucene.index.IndexReader indexReader() {
      checkState(!this.closed && !this.transferred, "Query snapshot is no longer available");
      return this.reference.getIndexSearcher().getIndexReader();
    }

    void setTermSelection(Optional<TermSelection> selection) {
      this.reference.setTermSelection(selection);
    }

    @Override
    public void setCancellationCheck(Runnable check) {
      this.cancellationCheck = check;
    }

    @Override
    public void disableQueryCache() {
      this.reference.getIndexSearcher().setQueryCache(null);
    }

    @Override
    public void validateComputedJoinKeys(SearchQuery query, List<FieldPath> paths)
        throws InvalidQueryException {
      var fields = bindComputed(query).orElseThrow();
      for (var path : paths) fields.requirePhysical(path, Optional.empty());
    }

    @Override
    public List<JoinField> joinFields(FieldPath path) throws InvalidQueryException {
      return LuceneSearchIndexReader.this.queryFactory.joinFields(path);
    }

    @Override
    public Optional<List<OrdinalJoinPartition>> ordinalJoinPartitions() {
      checkState(!this.closed && !this.transferred, "Query snapshot is no longer available");
      return Optional.of(
          List.of(
              new OrdinalJoinPartition(
                  this.reference.getIndexSearcher().getIndexReader(),
                  this::collectForeignMatches)));
    }

    private void collectForeignMatches(
        Operator predicate, org.apache.lucene.search.Collector collector, Runnable checkWork)
        throws IOException, InvalidQueryException {
      try (var ignored = LockGuard.with(LuceneSearchIndexReader.this.shutdownSharedLock)) {
        LuceneSearchIndexReader.this.ensureOpen("collectForeignMatches");
        checkState(!this.closed && !this.transferred, "Query snapshot is no longer available");
        var searcher = joinSearcher(checkWork);
        searcher.search(foreignJoinPredicate(predicate, searcher), collector);
      }
    }

    private LuceneIndexSearcher joinSearcher(Runnable checkWork) {
      // A self-join shares this pinned reader with the local query. Use an unprofiled searcher
      // over that same reader so membership collection cannot pollute the local query's plan.
      var searcher = LuceneIndexSearcher.create(this.reference.getIndexSearcher());
      searcher.setTimeout(
          () -> {
            checkWork.run();
            return false;
          });
      return searcher;
    }

    private org.apache.lucene.search.Query foreignJoinPredicate(
        Operator operator, LuceneIndexSearcher searcher) throws InvalidQueryException, IOException {
      var factory = LuceneSearchIndexReader.this.queryFactory;
      var predicate =
          factory.createQuery(
              operator,
              searcher.getIndexReader(),
              Optional.empty(),
              QueryOptimizationFlags.DEFAULT_OPTIONS,
              this.reference.getTermSelection());
      var rootFilter =
          factory.createQuery(
              AllDocumentsOperator.INSTANCE,
              searcher.getIndexReader(),
              Optional.empty(),
              QueryOptimizationFlags.DEFAULT_OPTIONS);
      return new BooleanQuery.Builder()
          .add(predicate, BooleanClause.Occur.FILTER)
          .add(rootFilter, BooleanClause.Occur.FILTER)
          .build();
    }

    @Override
    public void collectKeys(
        Operator operator,
        FieldPath path,
        JoinField.Type type,
        Consumer<BytesRef> keys,
        Runnable checkWork)
        throws IOException, InvalidQueryException {
      try (var ignored = LockGuard.with(LuceneSearchIndexReader.this.shutdownSharedLock)) {
        LuceneSearchIndexReader.this.ensureOpen("collectJoinKeys");
        collectKeysOnSnapshot(operator, path, type, keys, checkWork);
      }
    }

    private void collectKeysOnSnapshot(
        Operator operator,
        FieldPath path,
        JoinField.Type type,
        Consumer<BytesRef> keys,
        Runnable checkWork)
        throws IOException, InvalidQueryException {
      checkState(!this.closed && !this.transferred, "Query snapshot is no longer available");
      if (joinFields(path).stream().noneMatch(field -> field.type() == type)) {
        throw new InvalidQueryException("Join field does not support " + type);
      }
      var searcher = joinSearcher(checkWork);
      var query = foreignJoinPredicate(operator, searcher);
      String field = LuceneSearchIndexReader.this.queryFactory.joinColumn(path, type);
      // Collect sequentially: DocValues iterators and the bounded key collector are
      // execution-local.
      if (type == JoinField.Type.INT64) {
        collectIntegerKeys(searcher, query, field, keys, checkWork);
        return;
      }
      searcher.search(
          query,
          new SimpleCollector() {
            private SortedSetDocValues values = DocValues.emptySortedSet();
            private LongHashSet seen = new LongHashSet();

            @Override
            protected void doSetNextReader(LeafReaderContext context) throws IOException {
              checkWork.run();
              this.values = DocValues.getSortedSet(context.reader(), field);
              this.seen = new LongHashSet();
            }

            @Override
            public void collect(int doc) throws IOException {
              checkWork.run();
              if (this.values.advanceExact(doc)) {
                for (int i = 0; i < this.values.docValueCount(); i++) {
                  checkWork.run();
                  long ordinal = this.values.nextOrd();
                  if (this.seen.add(ordinal)) {
                    keys.accept(this.values.lookupOrd(ordinal));
                  }
                }
              }
            }

            @Override
            public ScoreMode scoreMode() {
              return ScoreMode.COMPLETE_NO_SCORES;
            }
          });
    }

    private void collectIntegerKeys(
        LuceneIndexSearcher searcher,
        org.apache.lucene.search.Query query,
        String field,
        Consumer<BytesRef> keys,
        Runnable checkWork)
        throws IOException {
      searcher.search(
          query,
          new SimpleCollector() {
            private SortedNumericDocValues values = DocValues.emptySortedNumeric();
            private final BytesRef scratch = new BytesRef(new byte[Long.BYTES]);

            @Override
            protected void doSetNextReader(LeafReaderContext context) throws IOException {
              checkWork.run();
              this.values = DocValues.getSortedNumeric(context.reader(), field);
            }

            @Override
            public void collect(int doc) throws IOException {
              checkWork.run();
              if (this.values.advanceExact(doc)) {
                for (int i = 0; i < this.values.docValueCount(); i++) {
                  checkWork.run();
                  // The bounded membership builder copies this borrowed buffer and deduplicates
                  // numeric values across documents, segments, and partitions.
                  NumericUtils.longToSortableBytes(this.values.nextValue(), this.scratch.bytes, 0);
                  keys.accept(this.scratch);
                }
              }
            }

            @Override
            public ScoreMode scoreMode() {
              return ScoreMode.COMPLETE_NO_SCORES;
            }
          });
    }

    @Override
    public SearchProducerAndMetaResults query(
        Query query,
        QueryCursorOptions options,
        BatchSizeStrategy strategy,
        QueryOptimizationFlags flags)
        throws IOException, InvalidQueryException, InterruptedException {
      try (var ignored = LockGuard.with(LuceneSearchIndexReader.this.shutdownSharedLock);
          var cancellation = QueryCancellation.withAdditionalCheck(this.cancellationCheck)) {
        LuceneSearchIndexReader.this.ensureOpen("executePinnedQuery");
        checkState(!this.closed && !this.transferred, "Query snapshot was already consumed");
        validateStoredSource(query);
        var result =
            LuceneSearchIndexReader.this.query(query, this.reference, options, strategy, flags);
        this.transferred = true;
        return result;
      }
    }

    @Override
    public SearchProducerAndMetaProducer intermediateQuery(
        SearchQuery query,
        QueryCursorOptions options,
        BatchSizeStrategy strategy,
        QueryOptimizationFlags flags)
        throws IOException, InvalidQueryException, InterruptedException {
      try (var ignored = LockGuard.with(LuceneSearchIndexReader.this.shutdownSharedLock);
          var cancellation = QueryCancellation.withAdditionalCheck(this.cancellationCheck)) {
        LuceneSearchIndexReader.this.ensureOpen("executePinnedQuery");
        checkState(!this.closed && !this.transferred, "Query snapshot was already consumed");
        validateStoredSource(query);
        var result =
            LuceneSearchIndexReader.this.intermediateQuery(
                query, this.reference, options, strategy, flags);
        this.transferred = true;
        return result;
      }
    }

    @Override
    public void close() throws IOException {
      if (!this.closed) {
        this.closed = true;
        if (!this.transferred) {
          this.reference.close();
        }
      }
    }
  }

  private Optional<ComputedBinding> bindComputed(SearchQuery query) throws InvalidQueryException {
    if (query.computedFields().isEmpty() || query.computedFields().get().names().isEmpty())
      return Optional.empty();
    var fields =
        new ComputedBinding(
            query.computedFields().get(),
            this.indexDefinition,
            this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
                DynamicFeatureFlags.COMPUTED_FIELD_PRUNING),
            this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
                DynamicFeatureFlags.COMPUTED_FIELD_MEMOIZATION));
    if (query.highlight().isPresent()) {
      fields.validatePhysicalPath(
          query.highlight().get().toBson().asDocument().get("path"),
          query.returnScope().map(scope -> scope.path()));
    }
    if (query instanceof CollectorQuery cq && cq.collector() instanceof FacetCollector facet) {
      for (var def : facet.facetDefinitions().values()) {
        validateComputedFacetGroup(fields, def, query.returnScope().map(scope -> scope.path()));
      }
    }
    if (query instanceof CollectorQuery cq && cq.collector() instanceof AggregationCollector agg) {
      for (var facet : agg.facets().values())
        validateComputedFacet(fields, facet, query.returnScope().map(scope -> scope.path()));
    }
    return Optional.of(fields);
  }

  private static void validateComputedFacet(
      ComputedBinding fields, AggregationFacetDefinition facet, Optional<FieldPath> owner)
      throws InvalidQueryException {
    validateComputedFacetGroup(fields, facet.group(), owner);
    for (var metric : facet.aggregations().values()) {
      if (metric.path().isPresent())
        fields.validatePhysicalPath(new BsonString(metric.path().get().toString()), owner);
    }
    for (var child : facet.facets().values()) validateComputedFacet(fields, child, owner);
  }

  private static void validateComputedFacetGroup(
      ComputedBinding fields, FacetDefinition facet, Optional<FieldPath> owner)
      throws InvalidQueryException {
    var scope = facet.embeddedDocument();
    fields.validatePhysicalPath(
        new BsonString(facet.path()), scope.map(s -> s.path()).or(() -> owner));
    if (scope.isPresent())
      fields.validatePhysicalOperator(scope.get().operator(), Optional.of(scope.get().path()));
  }

  private void validateStoredSource(Query query) throws InvalidQueryException {
    if (query.returnScope().isEmpty()
        && query.returnStoredSource()
        && this.indexDefinition.getStoredSource().isAllExcluded()) {
      throw new InvalidQueryException(
          "storedSource is not configured for this index. "
              + "For queries on 'embeddedDocument' fields with 'storedSource', "
              + "the 'returnScope' option must be populated");
    }
  }

  @Override
  public SearchProducerAndMetaResults query(
      Query query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InvalidQueryException, InterruptedException {
    validateStoredSource(query);
    try (LockGuard ignored = LockGuard.with(this.shutdownSharedLock)) {
      ensureOpen("query");
      var searcherReference = createSearcherReference(query.concurrent());
      try {
        return query(
            query,
            searcherReference,
            queryCursorOptions,
            batchSizeStrategy,
            queryOptimizationFlags);
      } catch (Exception e) {
        searcherReference.close();
        throw e;
      }
    }
  }

  private static QueryOptimizationFlags flagsForOpening(
      Query query, QueryOptimizationFlags suppliedFlags) {
    return query instanceof CollectorQuery cq
            && cq.hasFacetExclusions()
            && cq.computedFields().isPresent()
        ? suppliedFlags.forFacetOpening()
        : suppliedFlags;
  }

  private SearchProducerAndMetaResults query(
      Query query,
      LuceneIndexSearcherReference searcherReference,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags suppliedFlags)
      throws InvalidQueryException, IOException, InterruptedException {
    var queryOptimizationFlags = flagsForOpening(query, suppliedFlags);

    LuceneIndexSearcher indexSearcher = searcherReference.getIndexSearcher();
    return switch (query) {
      case VectorSearchQuery vectorSearchQuery -> {
        // This path is only for $vectorSearch over $search index. No need to support auto-embed
        // text queries here.
        Vector vector = Check.isPresent(vectorSearchQuery.criteria().queryVector(), "queryVector");
        var materializedQuery = new MaterializedVectorSearchQuery(vectorSearchQuery, vector);
        // Vector search query over search index
        org.apache.lucene.search.Query luceneQuery =
            Explain.isEnabled()
                ? this.queryFactory.createVectorSearchExplainQuery(
                    materializedQuery, indexSearcher.getIndexReader())
                : this.queryFactory.createVectorQuery(
                    materializedQuery, indexSearcher.getIndexReader());
        yield vectorSearchQuery(
            vectorSearchQuery, luceneQuery, searcherReference, batchSizeStrategy);
      }
      case SearchQuery searchQuery -> {
        var computed = bindComputed(searchQuery);
        Operator operator = getOperator(searchQuery);
        @Var
        org.apache.lucene.search.Query luceneQuery =
            Explain.isEnabled()
                ? this.queryFactory.createSearchExplainQuery(
                    operator,
                    indexSearcher.getIndexReader(),
                    searchQuery.returnScope(),
                    queryOptimizationFlags,
                    searcherReference.getTermSelection(),
                    computed)
                : this.queryFactory.createQuery(
                    operator,
                    indexSearcher.getIndexReader(),
                    searchQuery.returnScope(),
                    queryOptimizationFlags,
                    searcherReference.getTermSelection(),
                    computed);

        Optional<LuceneUnifiedHighlighter> unifiedHighlighter =
            this.highlighterContext.getHighlighterIfPresent(
                indexSearcher,
                searchQuery.highlight(),
                luceneQuery,
                operator,
                searchQuery.returnScope(),
                queryOptimizationFlags,
                path ->
                    computed.isEmpty()
                        || !computed
                            .get()
                            .hides(path, searchQuery.returnScope().map(scope -> scope.path())));

        Optional<LuceneScoreDetailsManager> scoreDetailsManager =
            LuceneScoreDetailsManager.getScoreDetailsManagerIfPresent(
                searchQuery.scoreDetails(), luceneQuery, queryOptimizationFlags);

        Optional<SequenceToken> searchAfter =
            searchQuery.pagination().map(Pagination::sequenceToken);

        Optional<Sort> indexSort = indexSortForQuery(indexSearcher);

        Optional<Sort> luceneSort =
            this.queryFactory.createSort(
                searchQuery.sortSpec(),
                searchAfter,
                indexSearcher.getFieldToSortableTypesMapping(),
                searchQuery.returnScope(),
                queryOptimizationFlags,
                indexSort,
                searchQuery.sortDrivesAggregation(),
                indexSearcher.getIndexReader(),
                embeddedScopedSortEnabled(searchQuery),
                computed);
        trackIndexSortMetrics(luceneSort, indexSort);

        luceneQuery =
            prepareSortedHitQuery(
                luceneQuery,
                luceneSort,
                indexSearcher,
                this.dynamicFeatureFlagRegistry,
                computed.isPresent() && !queryOptimizationFlags.omitSearchDocumentResults());

        yield switch (searchQuery) {
          case OperatorQuery operatorQuery ->
              operatorQuery(
                  operatorQuery,
                  luceneQuery,
                  searcherReference,
                  batchSizeStrategy,
                  unifiedHighlighter,
                  scoreDetailsManager,
                  luceneSort,
                  searchAfter,
                  queryCursorOptions,
                  queryOptimizationFlags);
          case CollectorQuery collectorQuery ->
              collectorQuery(
                  collectorQuery,
                  luceneQuery,
                  searcherReference,
                  batchSizeStrategy,
                  unifiedHighlighter,
                  scoreDetailsManager,
                  luceneSort,
                  searchAfter,
                  queryCursorOptions,
                  queryOptimizationFlags,
                  computed);
        };
      }
    };
  }

  @Override
  public SearchProducerAndMetaProducer intermediateQuery(
      SearchQuery query,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InvalidQueryException, InterruptedException {
    if (query.returnScope().isEmpty()
        && query.returnStoredSource()
        && this.indexDefinition.getStoredSource().isAllExcluded()) {
      throw new InvalidQueryException(
          "storedSource is not configured for this index. "
              + "For queries on 'embeddedDocument' fields with 'storedSource', "
              + "the 'returnScope' option must be populated");
    }
    try (LockGuard ignored = LockGuard.with(this.shutdownSharedLock)) {
      ensureOpen("query");
      var searcherReference = createSearcherReference(query.concurrent());
      try {
        return intermediateQuery(
            query,
            searcherReference,
            queryCursorOptions,
            batchSizeStrategy,
            queryOptimizationFlags);
      } catch (Exception e) {
        searcherReference.close();
        throw e;
      }
    }
  }

  private SearchProducerAndMetaProducer intermediateQuery(
      SearchQuery query,
      LuceneIndexSearcherReference searcherReference,
      QueryCursorOptions queryCursorOptions,
      BatchSizeStrategy batchSizeStrategy,
      QueryOptimizationFlags suppliedFlags)
      throws InvalidQueryException, IOException, InterruptedException {
    var queryOptimizationFlags = flagsForOpening(query, suppliedFlags);

    var computed = bindComputed(query);
    Operator operator = getOperator(query);
    LuceneIndexSearcher indexSearcher = searcherReference.getIndexSearcher();

    @Var
    org.apache.lucene.search.Query luceneQuery =
        Explain.isEnabled()
            ? this.queryFactory.createSearchExplainQuery(
                operator,
                indexSearcher.getIndexReader(),
                query.returnScope(),
                queryOptimizationFlags,
                searcherReference.getTermSelection(),
                computed)
            : this.queryFactory.createQuery(
                operator,
                indexSearcher.getIndexReader(),
                query.returnScope(),
                queryOptimizationFlags,
                searcherReference.getTermSelection(),
                computed);
    Optional<LuceneUnifiedHighlighter> unifiedHighlighter =
        this.highlighterContext.getHighlighterIfPresent(
            indexSearcher,
            query.highlight(),
            luceneQuery,
            operator,
            query.returnScope(),
            queryOptimizationFlags,
            path ->
                computed.isEmpty()
                    || !computed.get().hides(path, query.returnScope().map(scope -> scope.path())));

    Optional<LuceneScoreDetailsManager> scoreDetailsManager =
        LuceneScoreDetailsManager.getScoreDetailsManagerIfPresent(
            query.scoreDetails(), luceneQuery, queryOptimizationFlags);

    Optional<SequenceToken> searchAfter = query.pagination().map(Pagination::sequenceToken);

    Optional<Sort> indexSort = indexSortForQuery(indexSearcher);

    Optional<Sort> luceneSort =
        this.queryFactory.createSort(
            query.sortSpec(),
            searchAfter,
            indexSearcher.getFieldToSortableTypesMapping(),
            query.returnScope(),
            queryOptimizationFlags,
            indexSort,
            query.sortDrivesAggregation(),
            indexSearcher.getIndexReader(),
            embeddedScopedSortEnabled(query),
            computed);
    trackIndexSortMetrics(luceneSort, indexSort);

    luceneQuery =
        prepareSortedHitQuery(
            luceneQuery,
            luceneSort,
            indexSearcher,
            this.dynamicFeatureFlagRegistry,
            computed.isPresent() && !queryOptimizationFlags.omitSearchDocumentResults());

    return switch (query) {
      case OperatorQuery operatorQuery ->
          intermediateOperatorQuery(
              operatorQuery,
              luceneQuery,
              searcherReference,
              batchSizeStrategy,
              unifiedHighlighter,
              scoreDetailsManager,
              luceneSort,
              searchAfter,
              queryCursorOptions,
              queryOptimizationFlags);
      case CollectorQuery collectorQuery ->
          intermediateCollectorQuery(
              collectorQuery,
              luceneQuery,
              searcherReference,
              batchSizeStrategy,
              unifiedHighlighter,
              scoreDetailsManager,
              luceneSort,
              searchAfter,
              queryCursorOptions,
              queryOptimizationFlags,
              computed);
    };
  }

  /** returns number of mongodb docs in indexes with embedded documents. */
  @Override
  public long getNumEmbeddedRootDocuments() throws IOException, ReaderClosedException {
    try (LockGuard ignored = LockGuard.with(this.shutdownSharedLock)) {
      if (this.closed) {
        throw ReaderClosedException.create("getNumEmbeddedRootDocuments");
      }
      try (var searcherReference = createSearcherReference(false)) {
        if (this.featureFlags.isEnabled(Feature.ACCURATE_NUM_EMBEDDED_ROOT_DOCS_METRIC)) {
          return searcherReference
              .getIndexSearcher()
              .count(
                  new TermQuery(
                      new Term(
                          FieldName.MetaField.EMBEDDED_ROOT.getLuceneFieldName(),
                          FieldValue.EMBEDDED_ROOT_FIELD_VALUE)));
        }
        return Optional.ofNullable(
                searcherReference
                    .getIndexSearcher()
                    .collectionStatistics(FieldName.MetaField.EMBEDDED_ROOT.getLuceneFieldName()))
            .map(CollectionStatistics::docCount)
            .orElse(0L);
      }
    }
  }

  @Override
  public List<FieldInfos> getFieldInfos() throws IOException, ReaderClosedException {
    try (LockGuard ignored = LockGuard.with(this.shutdownSharedLock)) {
      if (this.closed) {
        throw ReaderClosedException.create("getFieldInfos");
      }
      try (var searcherReference = createSearcherReference(false)) {
        var fields =
            FieldInfos.getMergedFieldInfos(searcherReference.getIndexSearcher().getIndexReader());
        return List.of(
            LuceneIndexMappingExporter.publishedFields(
                fields, this.facetContext.getFieldDefinitionResolver()));
      }
    }
  }

  @Override
  public com.xgen.mongot.index.statistics.LuceneStatisticsSnapshot acquireStatisticsSnapshot()
      throws IOException, ReaderClosedException {
    try (LockGuard ignored = LockGuard.with(this.shutdownSharedLock)) {
      ensureOpen("acquireStatisticsSnapshot");
      try (var reference = createSearcherReference(false)) {
        return com.xgen.mongot.index.statistics.LuceneStatisticsSnapshot.retain(
            (org.apache.lucene.index.DirectoryReader) reference.getIndexSearcher().getIndexReader(),
            getTokenFacetsStateCacheSnapshot().heapBytes());
      }
    }
  }

  @Override
  public void refresh() throws IOException {
    try (LockGuard ignored = LockGuard.with(this.shutdownSharedLock)) {
      ensureOpen("refresh");
      this.searcherManager.maybeRefreshBlocking();
    }
  }

  @Override
  public void open() {
    try (LockGuard ignored = LockGuard.with(this.shutdownExclusiveLock)) {
      this.closed = false;
    }
  }

  /**
   * Must be called after ensuring all LuceneSearchResultBatchIterators returned by this
   * LuceneIndexReader will not be iterated anymore.
   */
  @Override
  public void close() {
    try (LockGuard ignored = LockGuard.with(this.shutdownExclusiveLock)) {
      this.closed = true;
    }
  }

  private SearchProducerAndMetaResults vectorSearchQuery(
      VectorSearchQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy)
      throws IOException, InvalidQueryException {

    LuceneSearchManager<QueryInfo> operatorSearchManager =
        this.luceneSearchManagerFactory.newVectorQueryManager(luceneQuery, query.criteria());

    var queryInfo =
        operatorSearchManager.initialSearch(
            searcherReference, batchSizeStrategy.adviseNextBatchSize());

    // TODO(CLOUDP-280897): remove count from interacting with vector search at all, we will not
    // surface count for vectorsearch.
    return new SearchProducerAndMetaResults(
        vectorSearchBatchProducer(
            operatorSearchManager,
            queryInfo.topDocs,
            queryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference),
        this.metaResultsBuilder.getCountMetaResults(queryInfo.topDocs, Count.DEFAULT.type()));
  }

  private SearchProducerAndMetaResults operatorQuery(
      OperatorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InvalidQueryException {

    LuceneSearchManager<QueryInfo> operatorSearchManager =
        this.luceneSearchManagerFactory.newOperatorManager(
            query, luceneQuery, luceneSort, searchAfter);

    var queryInfo =
        operatorSearchManager.initialSearch(
            searcherReference, batchSizeStrategy.adviseNextBatchSize());

    return new SearchProducerAndMetaResults(
        searchBatchProducer(
            query,
            operatorSearchManager,
            queryInfo.topDocs,
            queryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            unifiedHighlighter,
            scoreDetailsManager,
            queryCursorOptions,
            queryOptimizationFlags),
        this.metaResultsBuilder.getCountMetaResults(queryInfo.topDocs, query.count().type()));
  }

  /**
   * Evaluated per query (not cached) so a runtime toggle of the dynamic flag takes effect on
   * existing readers, matching how {@code DRILL_SIDEWAYS_FACETING} is evaluated.
   */
  private boolean embeddedScopedFacetsEnabled() {
    return this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
        DynamicFeatureFlags.ENABLE_EMBEDDED_SCOPED_FACET);
  }

  /**
   * Evaluated per query so a runtime toggle of the requested-bucket cap takes effect on existing
   * readers.
   */
  private boolean enforceRequestedBucketLimit() {
    return this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
        DynamicFeatureFlags.ENABLE_SEARCH_AGGREGATION_REQUESTED_BUCKET_LIMIT);
  }

  /** Evaluated per query so a runtime toggle takes effect, mirroring scoped facets. */
  private boolean embeddedScopedSortEnabled(SearchQuery query) {
    return query.rawSortSpec().stream()
            .flatMap(sort -> sort.getSortFields().stream())
            .anyMatch(
                field ->
                    field.options() instanceof UserFieldSortOptions options
                        && options.embeddedScope().isPresent())
        && this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
            DynamicFeatureFlags.ENABLE_EMBEDDED_SCOPED_SORT);
  }

  /**
   * Schema-checks the collector, lowers it once, and (when the DFF is on) rejects trees whose
   * requested bucket space exceeds {@link
   * com.xgen.mongot.index.query.aggregation.TopAggregationSpec#MAX_REQUESTED_BUCKETS} using that
   * already-built spec.
   */
  private LuceneAggregationPlanResolver.AggregationPlan resolveValidatedAggregationPlan(
      AggregationCollector aggregationCollector, CollectorQuery query, QueryOptimizationFlags flags)
      throws InvalidQueryException {
    try {
      AggregationValidator.validateAggregationQuery(
          aggregationCollector,
          this.facetContext.getFieldDefinitionResolver(),
          query.returnScope().map(ReturnScope::path),
          this.featureFlags.isEnabled(Feature.SEARCH_AGGREGATION));
      if (aggregationCollector.hasFacetExclusions() && drillSidewaysEnabled(flags)) {
        throw new InvalidQueryException(
            "doesNotAffect cannot be combined with aggregation metrics or nested facets.");
      }
      var scope = query.returnScope().map(ReturnScope::path);
      for (var facet : aggregationCollector.facets().values()) {
        this.facetContext.validateAggregationGroup(facet, scope);
      }
      LuceneAggregationPlanResolver.AggregationPlan aggregationPlan =
          LuceneAggregationPlanResolver.resolveAggregationPlan(
              this.facetContext, aggregationCollector, query.returnStoredSource(), scope);
      if (enforceRequestedBucketLimit()) {
        AggregationValidator.validateRequestedBuckets(aggregationPlan.rootSpec());
      }
      return aggregationPlan;
    } catch (AggregationValidator.AggregationValidationException e) {
      throw new InvalidQueryException(e.getMessage());
    }
  }

  private static void rejectScopedFacetsWithDrillSideways(FacetCollector facetCollector)
      throws InvalidQueryException {
    boolean hasScopedFacet =
        facetCollector.facetDefinitions().values().stream()
            .anyMatch(def -> def.embeddedDocument().isPresent());
    if (hasScopedFacet) {
      throw new InvalidQueryException(
          "embeddedDocument-scoped facets are not supported together with drill-sideways "
              + "(doesNotAffect) faceting. Remove the doesNotAffect option from the operator, or "
              + "the embeddedDocument block from the facet.");
    }
  }

  private boolean drillSidewaysEnabled(QueryOptimizationFlags flags) {
    return flags
        .partitionDrillSidewaysGate()
        .map(BooleanSupplier::getAsBoolean)
        .orElseGet(
            () ->
                this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
                    DynamicFeatureFlags.DRILL_SIDEWAYS_FACETING.getName(),
                    DynamicFeatureFlags.DRILL_SIDEWAYS_FACETING.getFallback()));
  }

  private Optional<FacetCollector> drillSidewaysCollector(
      FacetCollector facet,
      org.apache.lucene.search.Query hitQuery,
      boolean hasComputedFields,
      QueryOptimizationFlags flags)
      throws InvalidQueryException {
    if (facet.drillSidewaysInfo().isEmpty() || !drillSidewaysEnabled(flags)) {
      return Optional.empty();
    }
    rejectScopedFacetsWithDrillSideways(facet);
    // The optimized collector reconstructs a drill-down query and uses it to select hits.
    // Computed predicates need the original nested thresholds and gates for hits and facet counts.
    return Optional.of(
        hasComputedFields && LuceneSearchQueryFactoryDistributor.hasComputedPredicate(hitQuery)
            ? facet.withGenericDrillSideways(Explain.isEnabled())
            : facet);
  }

  @VisibleForTesting
  SearchProducerAndMetaResults collectorQuery(
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<ComputedBinding> computed)
      throws IOException, InvalidQueryException, InterruptedException {

    switch (query.collector()) {
      case FacetCollector facetCollector -> {
        this.facetContext.validateQuery(facetCollector, query.returnScope());

        var plannedFacet =
            drillSidewaysCollector(
                facetCollector, luceneQuery, computed.isPresent(), queryOptimizationFlags);
        if (plannedFacet.isPresent()) {
          var facet = plannedFacet.get();
          var optimizationStatus = facet.drillSidewaysInfo().orElseThrow().optimizationStatus();
          if (optimizationStatus == QueryOptimizationStatus.GENERIC) {
            return genericDrillSidewaysQuery(
                facet,
                query,
                luceneQuery,
                searcherReference,
                batchSizeStrategy,
                unifiedHighlighter,
                scoreDetailsManager,
                luceneSort,
                searchAfter,
                queryCursorOptions,
                query.returnScope(),
                queryOptimizationFlags,
                computed);
          } else if (optimizationStatus == QueryOptimizationStatus.OPTIMIZABLE) {
            return optimizedDrillSidewaysFacetCollectorQuery(
                facet,
                query,
                luceneQuery,
                searcherReference,
                batchSizeStrategy,
                unifiedHighlighter,
                scoreDetailsManager,
                luceneSort,
                searchAfter,
                queryCursorOptions,
                query.returnScope(),
                queryOptimizationFlags);
          }
        }
      }
      case AggregationCollector aggregationCollector -> {
        return aggregationCollectorQuery(
            aggregationCollector,
            query,
            luceneQuery,
            searcherReference,
            batchSizeStrategy,
            unifiedHighlighter,
            scoreDetailsManager,
            luceneSort,
            searchAfter,
            queryCursorOptions,
            queryOptimizationFlags,
            computed);
      }
    }

    return facetCollectorQuery(
        query,
        luceneQuery,
        searcherReference,
        batchSizeStrategy,
        unifiedHighlighter,
        scoreDetailsManager,
        luceneSort,
        searchAfter,
        queryCursorOptions,
        queryOptimizationFlags);
  }

  private record FacetHit(
      org.apache.lucene.search.Query predicate,
      Optional<LuceneUnifiedHighlighter> highlighter,
      Optional<LuceneScoreDetailsManager> details) {}

  private FacetHit groupedFacetHit(
      FacetCollector facet,
      CollectorQuery query,
      LuceneIndexSearcherReference reference,
      QueryOptimizationFlags flags,
      Optional<ComputedBinding> computed,
      Optional<Sort> sort,
      FacetHit original)
      throws InvalidQueryException, IOException {
    if (computed.isEmpty() || facet.operator() == ((FacetCollector) query.collector()).operator()) {
      return original;
    }
    var searcher = reference.getIndexSearcher();
    var hit =
        Explain.isEnabled()
            ? this.queryFactory.createSearchExplainQuery(
                facet.operator(),
                searcher.getIndexReader(),
                query.returnScope(),
                flags,
                reference.getTermSelection(),
                computed,
                Optional.of(getOperator(query)),
                facet.drillSidewaysInfo().orElseThrow().rewrittenSources())
            : this.queryFactory.createQuery(
                facet.operator(),
                searcher.getIndexReader(),
                query.returnScope(),
                flags,
                reference.getTermSelection(),
                computed);
    var highlighter =
        this.highlighterContext.getHighlighterIfPresent(
            searcher,
            query.highlight(),
            hit,
            getOperator(query),
            query.returnScope(),
            flags,
            path -> !computed.get().hides(path, query.returnScope().map(ReturnScope::path)));
    var details =
        LuceneScoreDetailsManager.getScoreDetailsManagerIfPresent(query.scoreDetails(), hit, flags);
    return new FacetHit(
        prepareSortedHitQuery(
            hit,
            sort,
            searcher,
            this.dynamicFeatureFlagRegistry,
            !flags.omitSearchDocumentResults()),
        highlighter,
        details);
  }

  // The facet search owns the transient BooleanQuery. The opening plan shares compiled clauses.
  private static org.apache.lucene.search.Query projectRequiredClauses(
      BooleanQuery full, List<Integer> excluded, boolean constantScore) {
    var builder = new BooleanQuery.Builder();
    builder.setMinimumNumberShouldMatch(full.getMinimumNumberShouldMatch());
    @Var int next = 0;
    for (int i = 0; i < full.clauses().size(); i++) {
      if (next < excluded.size() && i == excluded.get(next)) {
        next++;
      } else {
        builder.add(full.clauses().get(i));
      }
    }
    var selected = builder.build();
    return constantScore ? new ConstantScoreQuery(selected) : selected;
  }

  private Map<String, FacetQuery> compileFacetQueries(
      FacetCollector collector,
      LuceneIndexSearcherReference reference,
      Optional<ReturnScope> returnScope,
      QueryOptimizationFlags flags,
      Optional<ComputedBinding> computed)
      throws IOException, InvalidQueryException {
    var searcher = reference.getIndexSearcher();
    var exclusions = collector.drillSidewaysInfo().orElseThrow().requiredClauseExclusions();
    var compiled = new IdentityHashMap<Operator, org.apache.lucene.search.Query>();
    if (exclusions.isPresent() && computed.isPresent()) {
      QueryCancellation.check();
      var full =
          this.queryFactory.createQuery(
              collector.operator(),
              searcher.getIndexReader(),
              returnScope,
              flags,
              reference.getTermSelection(),
              computed);
      compiled.put(collector.operator(), full);
      var unwrapped = full instanceof ConstantScoreQuery constant ? constant.getQuery() : full;
      // Preserve the compiler's exact flat clause order and scoring/rewrite mode. If compilation
      // changes the shape, the ordinary projection compiler below is authoritative.
      var compound = (CompoundOperator) collector.operator();
      int filters = compound.filter().operators().size();
      int required = filters + compound.must().operators().size();
      if (unwrapped instanceof BooleanQuery conjunction
          && conjunction.clauses().size() >= required
          && conjunction.clauses().subList(0, filters).stream()
              .allMatch(clause -> clause.occur() == BooleanClause.Occur.FILTER)
          && conjunction.clauses().subList(filters, required).stream()
              .allMatch(clause -> clause.occur() == BooleanClause.Occur.MUST)
          && conjunction.clauses().subList(required, conjunction.clauses().size()).stream()
              .noneMatch(BooleanClause::isRequired)) {
        var predicates = new HashMap<String, Supplier<org.apache.lucene.search.Query>>();
        var uses = new HashMap<List<Integer>, Integer>();
        exclusions.get().values().forEach(positions -> uses.merge(positions, 1, Integer::sum));
        var suppliers = new HashMap<List<Integer>, Supplier<org.apache.lucene.search.Query>>();
        for (String name : collector.facetDefinitions().keySet()) {
          QueryCancellation.check();
          var positions = exclusions.get().getOrDefault(name, List.of());
          var supplier =
              suppliers.computeIfAbsent(
                  positions,
                  key ->
                      key.isEmpty()
                          ? () -> full
                          : GenericDrillSidewaysFactory.forAliases(
                              uses.get(key),
                              () ->
                                  projectRequiredClauses(
                                      conjunction, key, full instanceof ConstantScoreQuery)));
          predicates.put(name, supplier);
        }
        return GenericDrillSidewaysFactory.fromPredicates(
            predicates, collector, searcher, this.facetContext, returnScope);
      }
    }
    var predicates = new HashMap<String, org.apache.lucene.search.Query>();
    var compactPredicates = new HashMap<List<Integer>, org.apache.lucene.search.Query>();
    var operators = collector.drillSidewaysInfo().orElseThrow().facetOperators();
    for (String name : operators.keySet()) {
      QueryCancellation.check();
      var key = exclusions.map(positions -> positions.getOrDefault(name, List.of()));
      if (key.isPresent() && compactPredicates.containsKey(key.get())) {
        predicates.put(name, compactPredicates.get(key.get()));
        continue;
      }
      var operator = operators.get(name).orElse(AllDocumentsOperator.INSTANCE);
      @Var var predicate = compiled.get(operator);
      if (predicate == null) {
        predicate =
            this.queryFactory.createQuery(
                operator,
                searcher.getIndexReader(),
                returnScope,
                flags,
                reference.getTermSelection(),
                computed);
        compiled.put(operator, predicate);
      }
      if (key.isPresent()) {
        compactPredicates.put(key.get(), predicate);
      }
      predicates.put(name, predicate);
    }
    return GenericDrillSidewaysFactory.from(
        predicates, collector, searcher, this.facetContext, returnScope);
  }

  @VisibleForTesting
  SearchProducerAndMetaResults genericDrillSidewaysQuery(
      FacetCollector facetCollector,
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      Optional<ReturnScope> returnScope,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<ComputedBinding> computed)
      throws IOException, InvalidQueryException {
    var hit =
        groupedFacetHit(
            facetCollector,
            query,
            searcherReference,
            queryOptimizationFlags,
            computed,
            luceneSort,
            new FacetHit(luceneQuery, unifiedHighlighter, scoreDetailsManager));
    var facetToDrillSidewaysFacetQueries =
        compileFacetQueries(
            facetCollector, searcherReference, returnScope, queryOptimizationFlags, computed);

    LuceneSearchManager<
            LuceneFacetGenericDrillSidewaysSearchManager
                .GenericDrillSidewaysResultFacetCollectorQueryInfo>
        facetSearchManager =
            this.luceneSearchManagerFactory.newFacetGenericDrillSidewaysCollectorManager(
                hit.predicate(),
                facetToDrillSidewaysFacetQueries,
                luceneSort,
                searchAfter,
                query.concurrent(),
                this.concurrentSearchExecutor,
                this.dynamicFeatureFlagRegistry);
    var collectorQueryInfo =
        facetSearchManager.initialSearch(
            searcherReference, batchSizeStrategy.adviseNextBatchSize());

    return new SearchProducerAndMetaResults(
        searchBatchProducer(
            query,
            // Refills use only the hit predicate. Release compiled facet projections after opening.
            this.luceneSearchManagerFactory.newFacetCollectorManager(
                hit.predicate(), luceneSort, searchAfter),
            collectorQueryInfo.topDocs,
            collectorQueryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            hit.highlighter(),
            hit.details(),
            queryCursorOptions,
            queryOptimizationFlags),
        this.metaResultsBuilder.buildDrillSidewaysFacetMetaResults(
            searcherReference,
            collectorQueryInfo.topDocs,
            query,
            facetName -> Optional.ofNullable(collectorQueryInfo.facetResults.get(facetName))));
  }

  private org.apache.lucene.search.Query drillSidewaysBaseQuery(
      FacetCollector collector,
      LuceneIndexSearcherReference reference,
      Optional<ReturnScope> returnScope,
      QueryOptimizationFlags flags,
      Optional<ComputedBinding> computed)
      throws IOException, InvalidQueryException {
    var preFilter = collector.drillSidewaysInfo().orElseThrow().preFilter();
    var base =
        this.queryFactory.createQuery(
            preFilter.orElse(AllDocumentsOperator.INSTANCE),
            reference.getIndexSearcher().getIndexReader(),
            returnScope,
            flags,
            reference.getTermSelection(),
            computed);
    // The implicit base contributes the same constant score to every document in the return scope.
    return preFilter.isEmpty() ? new ConstantScoreQuery(base) : base;
  }

  @VisibleForTesting
  SearchProducerAndMetaResults optimizedDrillSidewaysFacetCollectorQuery(
      FacetCollector facetCollector,
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      Optional<ReturnScope> returnScope,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InvalidQueryException {
    var computed = bindComputed(query);

    // Create Lucene queries for each facet
    Map<String, org.apache.lucene.search.Query> facetToDrillDownQueries;
    Optional<DrillSidewaysInfoBuilder.DrillSidewaysInfo> drillSidewaysInfoOptional =
        facetCollector.drillSidewaysInfo();
    if (drillSidewaysInfoOptional.isPresent()) {
      facetToDrillDownQueries =
          CheckedStream.from(
                  drillSidewaysInfoOptional.get().facetOperators().entrySet().stream()
                      .filter(entry -> entry.getValue().isPresent())) // Filter out empty entries
              .<String, org.apache.lucene.search.Query, RuntimeException, IOException,
                  InvalidQueryException>
                  collectToMapCheckedBiValueException(
                      Map.Entry::getKey,
                      entry ->
                          this.queryFactory.createQuery(
                              entry.getValue().get(),
                              searcherReference.getIndexSearcher().getIndexReader(),
                              returnScope,
                              queryOptimizationFlags,
                              searcherReference.getTermSelection(),
                              computed));
    } else {
      throw new IllegalStateException("facetCollector.drillSidewaysInfo() is not present.");
    }

    var baseQuery =
        drillSidewaysBaseQuery(
            facetCollector, searcherReference, returnScope, queryOptimizationFlags, computed);

    var luceneDrillSideways =
        OptimizedDrillSidewaysFactory.from(
            baseQuery,
            facetToDrillDownQueries,
            facetCollector,
            searcherReference.getIndexSearcher(),
            this.facetContext,
            returnScope,
            query.concurrent(),
            this.concurrentSearchExecutor,
            this.dynamicFeatureFlagRegistry);

    LuceneSearchManager<
            LuceneFacetOptimizedDrillSidewaysSearchManager
                .OptimizedDrillSidewaysFacetCollectorQueryInfo>
        facetSearchManager =
            this.luceneSearchManagerFactory.newOptimizedDrillSidewaysCollectorManager(
                luceneQuery, luceneDrillSideways, luceneSort, searchAfter);
    var collectorQueryInfo =
        facetSearchManager.initialSearch(
            searcherReference, batchSizeStrategy.adviseNextBatchSize());

    return new SearchProducerAndMetaResults(
        searchBatchProducer(
            query,
            facetSearchManager,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            unifiedHighlighter,
            scoreDetailsManager,
            queryCursorOptions,
            queryOptimizationFlags),
        this.metaResultsBuilder.buildDrillSidewaysFacetMetaResults(
            searcherReference,
            collectorQueryInfo.topDocs,
            query,
            facetName -> Optional.ofNullable(collectorQueryInfo.drillSidewaysResult)));
  }

  @VisibleForTesting
  SearchProducerAndMetaResults facetCollectorQuery(
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InterruptedException, InvalidQueryException {
    LuceneSearchManager<FacetCollectorQueryInfo> facetSearchManager =
        this.luceneSearchManagerFactory.newFacetCollectorManager(
            luceneQuery, luceneSort, searchAfter);

    var collectorQueryInfo =
        facetSearchManager.initialSearch(
            searcherReference, batchSizeStrategy.adviseNextBatchSize());

    return new SearchProducerAndMetaResults(
        searchBatchProducer(
            query,
            facetSearchManager,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            unifiedHighlighter,
            scoreDetailsManager,
            queryCursorOptions,
            queryOptimizationFlags),
        this.metaResultsBuilder.buildFacetMetaResults(
            searcherReference,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.collector,
            query,
            query.concurrent(),
            embeddedScopedFacetsEnabled(),
            bindComputed(query)));
  }

  @VisibleForTesting
  SearchProducerAndMetaResults aggregationCollectorQuery(
      AggregationCollector aggregationCollector,
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<ComputedBinding> computed)
      throws IOException, InterruptedException, InvalidQueryException {
    LuceneAggregationPlanResolver.AggregationPlan aggregationPlan =
        resolveValidatedAggregationPlan(aggregationCollector, query, queryOptimizationFlags);
    validateAggregationBucketLimit(
        aggregationCollector, searcherReference, query.returnScope().map(ReturnScope::path));
    // Always 0 here: a partitioned index routes aggregation through
    // intermediateAggregationCollectorQuery instead, so this path only ever serves a
    // single-partition index.
    LuceneSearchManager<AggregationQueryInfo> aggregationSearchManager =
        this.luceneSearchManagerFactory.newAggregationManager(
            luceneQuery,
            luceneSort,
            metricSort(
                query.rawSortSpec(), query, searcherReference, queryOptimizationFlags, computed),
            metricSort(
                query.rawSortSpec().map(SortSpec::invert),
                query,
                searcherReference,
                queryOptimizationFlags,
                computed),
            searchAfter,
            aggregationPlan,
            this.indexPartitionId,
            // This result is never count-merged with another, so the reduce may prune to top-N
            // before resolving terms.
            /* applyLimitOnReduce= */ true,
            queryOptimizationFlags.omitSearchDocumentResults() && computed.isPresent());

    AggregationQueryInfo collectorQueryInfo =
        aggregationSearchManager.initialSearch(
            searcherReference, batchSizeStrategy.adviseNextBatchSize());

    return new SearchProducerAndMetaResults(
        searchBatchProducer(
            query,
            aggregationSearchManager,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            unifiedHighlighter,
            scoreDetailsManager,
            queryCursorOptions,
            queryOptimizationFlags),
        this.metaResultsBuilder.buildAggregationMetaResults(
            searcherReference,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.getAggregationResult(),
            query,
            query.concurrent()));
  }

  private Optional<Sort> metricSort(
      Optional<SortSpec> declared,
      CollectorQuery query,
      LuceneIndexSearcherReference reference,
      QueryOptimizationFlags flags,
      Optional<ComputedBinding> computed)
      throws InvalidQueryException, IOException {
    if (declared.isEmpty()) {
      return Optional.empty();
    }
    var searcher = reference.getIndexSearcher();
    return this.queryFactory.createSort(
        declared,
        Optional.empty(),
        searcher.getFieldToSortableTypesMapping(),
        query.returnScope(),
        flags,
        Optional.empty(),
        true,
        searcher.getIndexReader(),
        embeddedScopedSortEnabled(query),
        computed);
  }

  private SearchProducerAndMetaProducer intermediateAggregationCollectorQuery(
      AggregationCollector aggregationCollector,
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<ComputedBinding> computed)
      throws IOException, InterruptedException, InvalidQueryException {
    LuceneAggregationPlanResolver.AggregationPlan aggregationPlan =
        resolveValidatedAggregationPlan(aggregationCollector, query, queryOptimizationFlags);
    validateAggregationBucketLimit(
        aggregationCollector, searcherReference, query.returnScope().map(ReturnScope::path));
    // The reader's own partition, since a partitioned index has one reader per partition and
    // fans out over them. first/last need it because doc ids only order documents within a
    // single partition.
    LuceneSearchManager<AggregationQueryInfo> aggregationSearchManager =
        this.luceneSearchManagerFactory.newAggregationManager(
            luceneQuery,
            luceneSort,
            metricSort(
                query.rawSortSpec(), query, searcherReference, queryOptimizationFlags, computed),
            metricSort(
                query.rawSortSpec().map(SortSpec::invert),
                query,
                searcherReference,
                queryOptimizationFlags,
                computed),
            searchAfter,
            aggregationPlan,
            this.indexPartitionId,
            // Intermediate results are count-merged across partitions or shards afterwards, so
            // they must carry full cardinality.
            /* applyLimitOnReduce= */ false,
            queryOptimizationFlags.omitSearchDocumentResults() && computed.isPresent());

    AggregationQueryInfo collectorQueryInfo =
        aggregationSearchManager.initialSearch(
            searcherReference, batchSizeStrategy.adviseNextBatchSize());

    checkState(
        collectorQueryInfo.topDocs.totalHits.relation() == TotalHits.Relation.EQUAL_TO,
        "AggregationIntermediateBatchProducer requires an exact count.");

    List<Integer> sortDirections =
        query
            .rawSortSpec()
            .map(LuceneSearchIndexReader::aggregationSortDirections)
            .orElse(List.of());
    ShardMergeAliasPlan aliasPlan =
        ShardMergeAliasPlan.from(aggregationPlan.rootSpec(), sortDirections);

    BatchProducer intermediateProducer =
        new AggregationIntermediateBatchProducer(
            collectorQueryInfo.getAggregationResult(),
            collectorQueryInfo.topDocs.totalHits.value(),
            aliasPlan);

    return new SearchProducerAndMetaProducer(
        searchBatchProducer(
            query,
            aggregationSearchManager,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            unifiedHighlighter,
            scoreDetailsManager,
            queryCursorOptions,
            queryOptimizationFlags),
        intermediateProducer);
  }

  private SearchProducerAndMetaProducer intermediateOperatorQuery(
      OperatorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InvalidQueryException {

    LuceneSearchManager<QueryInfo> searchManager =
        this.luceneSearchManagerFactory.newOperatorManager(
            query, luceneQuery, luceneSort, searchAfter);

    var queryInfo =
        searchManager.initialSearch(searcherReference, batchSizeStrategy.adviseNextBatchSize());

    return new SearchProducerAndMetaProducer(
        searchBatchProducer(
            query,
            searchManager,
            queryInfo.topDocs,
            queryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            unifiedHighlighter,
            scoreDetailsManager,
            queryCursorOptions,
            queryOptimizationFlags),
        new CountMetaBatchProducer(queryInfo.topDocs.totalHits.value()));
  }

  private SearchProducerAndMetaProducer intermediateCollectorQuery(
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<ComputedBinding> computed)
      throws IOException, InvalidQueryException, InterruptedException {

    switch (query.collector()) {
      case FacetCollector facetCollector -> {
        this.facetContext.validateQuery(facetCollector, query.returnScope());
        var plannedFacet =
            drillSidewaysCollector(
                facetCollector, luceneQuery, computed.isPresent(), queryOptimizationFlags);
        if (plannedFacet.isPresent()) {
          var facet = plannedFacet.get();
          var optimizationStatus = facet.drillSidewaysInfo().orElseThrow().optimizationStatus();

          if (optimizationStatus == QueryOptimizationStatus.OPTIMIZABLE) {
            return optimizedDrillSidewaysIntermediateQuery(
                facet,
                query,
                luceneQuery,
                searcherReference,
                batchSizeStrategy,
                unifiedHighlighter,
                scoreDetailsManager,
                luceneSort,
                searchAfter,
                queryCursorOptions,
                query.returnScope(),
                queryOptimizationFlags);
          } else if (optimizationStatus == QueryOptimizationStatus.GENERIC) {
            return genericDrillSidewaysIntermediateQuery(
                facet,
                query,
                luceneQuery,
                searcherReference,
                batchSizeStrategy,
                unifiedHighlighter,
                scoreDetailsManager,
                luceneSort,
                searchAfter,
                queryCursorOptions,
                query.returnScope(),
                queryOptimizationFlags,
                computed);
          }
        }
      }
      case AggregationCollector aggregationCollector -> {
        return intermediateAggregationCollectorQuery(
            aggregationCollector,
            query,
            luceneQuery,
            searcherReference,
            batchSizeStrategy,
            unifiedHighlighter,
            scoreDetailsManager,
            luceneSort,
            searchAfter,
            queryCursorOptions,
            queryOptimizationFlags,
            computed);
      }
    }
    return intermediateFacetCollectorQuery(
        query,
        luceneQuery,
        searcherReference,
        batchSizeStrategy,
        unifiedHighlighter,
        scoreDetailsManager,
        luceneSort,
        searchAfter,
        queryCursorOptions,
        queryOptimizationFlags);
  }

  private SearchProducerAndMetaProducer genericDrillSidewaysIntermediateQuery(
      FacetCollector facetCollector,
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      Optional<ReturnScope> returnScope,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<ComputedBinding> computed)
      throws IOException, InvalidQueryException, InterruptedException {
    var hit =
        groupedFacetHit(
            facetCollector,
            query,
            searcherReference,
            queryOptimizationFlags,
            computed,
            luceneSort,
            new FacetHit(luceneQuery, unifiedHighlighter, scoreDetailsManager));
    var facetToLuceneDrillSideways =
        compileFacetQueries(
            facetCollector, searcherReference, returnScope, queryOptimizationFlags, computed);

    LuceneSearchManager<
            LuceneFacetGenericDrillSidewaysSearchManager
                .GenericDrillSidewaysResultFacetCollectorQueryInfo>
        facetSearchManager =
            this.luceneSearchManagerFactory.newFacetGenericDrillSidewaysCollectorManager(
                hit.predicate(),
                facetToLuceneDrillSideways,
                luceneSort,
                searchAfter,
                query.concurrent(),
                this.concurrentSearchExecutor,
                this.dynamicFeatureFlagRegistry);
    LuceneFacetGenericDrillSidewaysSearchManager.GenericDrillSidewaysResultFacetCollectorQueryInfo
        collectorQueryInfo =
            facetSearchManager.initialSearch(
                searcherReference, batchSizeStrategy.adviseNextBatchSize());

    return new SearchProducerAndMetaProducer(
        searchBatchProducer(
            query,
            // Refills use only the hit predicate. Release compiled facet projections after opening.
            this.luceneSearchManagerFactory.newFacetCollectorManager(
                hit.predicate(), luceneSort, searchAfter),
            collectorQueryInfo.topDocs,
            collectorQueryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            hit.highlighter(),
            hit.details(),
            queryCursorOptions,
            queryOptimizationFlags),
        drillSidewaysFacetMetaBatchProducer(
            query,
            this.facetContext,
            searcherReference,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.facetResults));
  }

  private SearchProducerAndMetaProducer optimizedDrillSidewaysIntermediateQuery(
      FacetCollector facetCollector,
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      Optional<ReturnScope> returnScope,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InvalidQueryException, InterruptedException {
    var computed = bindComputed(query);

    // Create Lucene queries for each facet
    Map<String, org.apache.lucene.search.Query> facetToDrillDownQueries;
    Optional<DrillSidewaysInfoBuilder.DrillSidewaysInfo> drillSidewaysInfoOptional =
        facetCollector.drillSidewaysInfo();
    if (drillSidewaysInfoOptional.isPresent()) {
      facetToDrillDownQueries =
          CheckedStream.from(
                  drillSidewaysInfoOptional.get().facetOperators().entrySet().stream()
                      .filter(entry -> entry.getValue().isPresent())) // Filter out empty entries
              .<String, org.apache.lucene.search.Query, RuntimeException, IOException,
                  InvalidQueryException>
                  collectToMapCheckedBiValueException(
                      Map.Entry::getKey,
                      entry ->
                          this.queryFactory.createQuery(
                              entry.getValue().get(),
                              searcherReference.getIndexSearcher().getIndexReader(),
                              returnScope,
                              queryOptimizationFlags,
                              searcherReference.getTermSelection(),
                              computed));
    } else {
      throw new IllegalStateException("facetCollector.drillSidewaysInfo() is not present.");
    }

    var baseQuery =
        drillSidewaysBaseQuery(
            facetCollector, searcherReference, returnScope, queryOptimizationFlags, computed);

    var luceneDrillSideways =
        OptimizedDrillSidewaysFactory.from(
            baseQuery,
            facetToDrillDownQueries,
            facetCollector,
            searcherReference.getIndexSearcher(),
            this.facetContext,
            returnScope,
            query.concurrent(),
            Optional.empty(),
            this.dynamicFeatureFlagRegistry);

    LuceneSearchManager<
            LuceneFacetOptimizedDrillSidewaysSearchManager
                .OptimizedDrillSidewaysFacetCollectorQueryInfo>
        facetSearchManager =
            this.luceneSearchManagerFactory.newOptimizedDrillSidewaysCollectorManager(
                luceneQuery, luceneDrillSideways, luceneSort, searchAfter);
    var collectorQueryInfo =
        facetSearchManager.initialSearch(
            searcherReference, batchSizeStrategy.adviseNextBatchSize());

    Optional<FacetFeatureExplainer> facetExplainer =
        LuceneFacetResultUtil.getFacetFeatureExplainer();

    return new SearchProducerAndMetaProducer(
        searchBatchProducer(
            query,
            facetSearchManager,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            unifiedHighlighter,
            scoreDetailsManager,
            queryCursorOptions,
            queryOptimizationFlags),
        LuceneFacetDrillSidewaysMetaBatchProducerFactory.create(
            query,
            this.facetContext,
            searcherReference,
            collectorQueryInfo.topDocs,
            facetName -> Optional.ofNullable(collectorQueryInfo.drillSidewaysResult),
            facetExplainer));
  }

  private SearchProducerAndMetaProducer intermediateFacetCollectorQuery(
      CollectorQuery query,
      org.apache.lucene.search.Query luceneQuery,
      LuceneIndexSearcherReference searcherReference,
      BatchSizeStrategy batchSizeStrategy,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      Optional<Sort> luceneSort,
      Optional<SequenceToken> searchAfter,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags)
      throws IOException, InterruptedException, InvalidQueryException {
    LuceneSearchManager<FacetCollectorQueryInfo> searchManager =
        this.luceneSearchManagerFactory.newFacetCollectorManager(
            luceneQuery, luceneSort, searchAfter);

    var collectorQueryInfo =
        searchManager.initialSearch(searcherReference, batchSizeStrategy.adviseNextBatchSize());

    // The SearchProducer is the owner of the searcherReference and in charge of closing it.
    // metaBatchProducer() uses the searcherReference here to initialize the MetaProducer, but does
    // not store it.
    return new SearchProducerAndMetaProducer(
        searchBatchProducer(
            query,
            searchManager,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.luceneExhausted,
            batchSizeStrategy,
            searcherReference,
            unifiedHighlighter,
            scoreDetailsManager,
            queryCursorOptions,
            queryOptimizationFlags),
        facetMetaBatchProducer(
            query,
            this.facetContext,
            searcherReference,
            collectorQueryInfo.topDocs,
            collectorQueryInfo.collector,
            this.concurrentSearchExecutor));
  }

  private BatchProducer searchBatchProducer(
      SearchQuery query,
      LuceneSearchManager<? extends QueryInfo> searchManager,
      TopDocs initDocs,
      boolean luceneExhausted,
      BatchSizeStrategy batchSizeStrategy,
      LuceneIndexSearcherReference searcherReference,
      Optional<LuceneUnifiedHighlighter> unifiedHighlighter,
      Optional<LuceneScoreDetailsManager> scoreDetailsManager,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags) {

    var spec = new ProjectSpec(query.returnStoredSource(), this.indexDefinition.getStoredSource());
    return new MeteredBatchProducer(
        queryOptimizationFlags.omitSearchDocumentResults()
            ? new EmptySearchBatchProducer(Optional.of(searcherReference))
            : new LuceneSearchBatchProducer(
                searcherReference,
                searchManager,
                initDocs,
                luceneExhausted,
                unifiedHighlighter,
                scoreDetailsManager,
                batchSizeStrategy,
                ProjectFactory.build(spec, searcherReference.getIndexSearcher().getIndexReader()),
                this.queryingMetricsUpdater,
                queryCursorOptions,
                query
                    .sortSpec()
                    .map(s -> s instanceof com.xgen.mongot.index.query.sort.Sort)
                    .orElse(false),
                query.pagination().map(Pagination::sequenceToken),
                query.returnScope().isPresent(),
                SearchResult::new,
                this.indexPartitionId,
                this.indexDefinition.getSort().isPresent()),
        this.queryingMetricsUpdater);
  }

  private BatchProducer vectorSearchBatchProducer(
      LuceneSearchManager<QueryInfo> searchManager,
      TopDocs initDocs,
      boolean luceneExhausted,
      BatchSizeStrategy batchSizeStrategy,
      LuceneIndexSearcherReference searcherReference) {

    var spec = new ProjectSpec(false, this.indexDefinition.getStoredSource());
    return new MeteredBatchProducer(
        new LuceneSearchBatchProducer(
            searcherReference,
            searchManager,
            initDocs,
            luceneExhausted,
            Optional.empty(),
            Optional.empty(),
            batchSizeStrategy,
            ProjectFactory.build(spec, searcherReference.getIndexSearcher().getIndexReader()),
            this.queryingMetricsUpdater,
            QueryCursorOptions.empty(),
            false,
            Optional.empty(),
            false,
            VectorSearchResult::create,
            this.indexPartitionId,
            false),
        this.queryingMetricsUpdater);
  }

  private BatchProducer facetMetaBatchProducer(
      CollectorQuery collectorQuery,
      LuceneFacetContext facetContext,
      LuceneIndexSearcherReference searcherReference,
      TopDocs topDocs,
      FacetsCollector facetsCollector,
      Optional<NamedExecutorService> concurrentSearchExecutor)
      throws IOException, InterruptedException, InvalidQueryException {

    return LuceneFacetCollectorMetaBatchProducerFactory.create(
        collectorQuery,
        facetContext,
        searcherReference,
        topDocs,
        facetsCollector,
        concurrentSearchExecutor,
        this.queryFactory,
        embeddedScopedFacetsEnabled(),
        bindComputed(collectorQuery));
  }

  private BatchProducer drillSidewaysFacetMetaBatchProducer(
      CollectorQuery collectorQuery,
      LuceneFacetContext facetContext,
      LuceneIndexSearcherReference searcherReference,
      TopDocs topDocs,
      Map<String, DrillSidewaysResult> facetToDrillSidewaysResult)
      throws IOException, InterruptedException, InvalidQueryException {

    Optional<FacetFeatureExplainer> facetExplainer =
        LuceneFacetResultUtil.getFacetFeatureExplainer();
    return LuceneFacetDrillSidewaysMetaBatchProducerFactory.create(
        collectorQuery,
        facetContext,
        searcherReference,
        topDocs,
        facetName -> Optional.ofNullable(facetToDrillSidewaysResult.get(facetName)),
        facetExplainer);
  }

  @GuardedBy("shutdownSharedLock")
  private void ensureOpen(String methodName) {
    checkState(!this.closed, "cannot call %s() after to close()", methodName);
  }

  @GuardedBy("shutdownSharedLock")
  private LuceneIndexSearcherReference createSearcherReference(boolean concurrentQuery)
      throws IOException {
    return concurrentQuery && this.concurrentSearchExecutor.isPresent()
        ? LuceneIndexSearcherReference.create(
            this.searcherManager,
            this.concurrentSearchExecutor.get(),
            this.queryingMetricsUpdater,
            this.featureFlags)
        : LuceneIndexSearcherReference.create(
            this.searcherManager, this.queryingMetricsUpdater, this.featureFlags);
  }

  private Optional<Sort> indexSortForQuery(LuceneIndexSearcher searcher) {
    if (!this.featureFlags.isEnabled(Feature.SORTED_INDEX)) {
      return Optional.empty();
    }
    var reader = searcher.getIndexReader();
    if (!reader.leaves().isEmpty()) {
      return IndexSortUtils.extractFirstIndexSort(reader);
    }
    // A partition with no segments still validates tokens from populated partitions. It must
    // reserve the same positions for native nullness companions before it has leaf metadata.
    return this.indexDefinition
        .getSort()
        .map(
            sort ->
                new LuceneIndexSortFactory(this.facetContext.getFieldDefinitionResolver())
                    .createIndexSort(sort));
  }

  @VisibleForTesting
  void trackIndexSortMetrics(Optional<Sort> luceneSort, Optional<Sort> indexSort) {
    // track Index sort metrics
    if (luceneSort.isPresent()
        && indexSort.isPresent()
        && IndexSortUtils.usesIndexSort(luceneSort.get(), indexSort.get())) {
      this.queryingMetricsUpdater.getBenefitFromIndexSortCounter().increment();
    }
  }

  /**
   * Use a repeatable root scorer for sorted hits with a computed predicate. The request searcher is
   * private to the pinned reader and its cursor. Other sorted queries follow the bulk-scorer
   * mitigation below.
   *
   * <p>Mitigates a Lucene 10.4 {@code DenseConjunctionBulkScorer} regression on sorted searches.
   * When a (non-relevance) {@code sort} is present, the search is collected by a {@code
   * TopFieldCollector} whose competitive iterator makes sort-without-sorted-index cheap by pruning
   * non-competitive docs. Lucene 10.4's {@code DenseConjunctionBulkScorer} streams every matching
   * doc through a per-window bitset, defeating that pruning and causing over-collection. Wrapping
   * the top-level query in {@link DisableBulkScorerQuery} forces {@code Weight.DefaultBulkScorer},
   * which honors the collector's competitive iterator, restoring the Lucene 10.1 path. Gated by
   * {@link DynamicFeatureFlags#DISABLE_BULK_SCORER_QUERY_FOR_SORT}.
   */
  @VisibleForTesting
  static org.apache.lucene.search.Query prepareSortedHitQuery(
      org.apache.lucene.search.Query luceneQuery,
      Optional<Sort> luceneSort,
      LuceneIndexSearcher requestSearcher,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry,
      boolean hasComputedFieldsForHits) {
    if (luceneSort.isPresent()
        && hasComputedFieldsForHits
        && LuceneSearchQueryFactoryDistributor.hasComputedPredicate(luceneQuery)) {
      // Each request owns its searcher. A physical subfilter entering the shared cache between
      // collection and replay can replace a two-phase scorer with exact cached document IDs and
      // change which fallible branch is confirmed first.
      requestSearcher.setQueryCache(null);
      return DisableBulkScorerQuery.forSortedComputedHits(luceneQuery);
    }
    if (luceneSort.isPresent()
        && dynamicFeatureFlagRegistry.evaluateClusterInvariant(
            DynamicFeatureFlags.DISABLE_BULK_SCORER_QUERY_FOR_SORT)) {
      return new DisableBulkScorerQuery(luceneQuery);
    }
    return luceneQuery;
  }

  static Operator getOperator(SearchQuery query) {
    return switch (query) {
      case OperatorQuery operatorQuery -> operatorQuery.operator();
      case CollectorQuery collectorQuery -> getCollectorOperator(collectorQuery.collector());
    };
  }

  private static Operator getCollectorOperator(Collector collector) {
    return switch (collector) {
      case FacetCollector facetCollector -> facetCollector.operator();
      case AggregationCollector aggregationCollector -> aggregationCollector.operator();
    };
  }

  /**
   * Returns whether the MAX_STRING_FACET_CARDINALITY_METRIC feature flag is enabled.
   *
   * @return true if the feature flag is enabled, false otherwise
   */
  public boolean maxFacetCardinalityMetricEnabled() {
    return this.featureFlags.isEnabled(Feature.MAX_STRING_FACET_CARDINALITY_METRIC);
  }

  /**
   * Plan-time bucket-limit guard (gated by the {@code enableSearchAggregationBucketLimit} dynamic
   * feature flag): rejects the aggregation before any bucket state is allocated when the estimated
   * total bucket count exceeds {@code aggregationMaxBuckets}. The estimate assumes every unique
   * grouping value survives the filter, so it over-rejects rather than risking an OOM.
   */
  private void validateAggregationBucketLimit(
      AggregationCollector aggregationCollector,
      LuceneIndexSearcherReference searcherReference,
      Optional<FieldPath> scope)
      throws IOException, InvalidQueryException {
    if (!this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
        DynamicFeatureFlags.SEARCH_AGGREGATION_BUCKET_LIMIT)) {
      return;
    }
    try {
      AggregationValidator.validateBucketLimit(
          aggregationCollector,
          searcherReference.getIndexSearcher().getIndexReader(),
          this.aggregationMaxBuckets,
          scope);
    } catch (AggregationValidator.AggregationValidationException e) {
      getSearchAggregationMetricsReporter().recordBucketLimitRejection();
      throw new InvalidQueryException(e.getMessage());
    }
  }

  /**
   * Returns the maximum cardinality across all stringFacet fields for the per index metric.
   *
   * @return the maximum cardinality, or 0 if no stringFacet fields are indexed or if the reader is
   *     closed
   */
  public int getMaxStringFacetCardinality() {
    try (LockGuard ignored = LockGuard.with(this.shutdownSharedLock)) {
      if (!maxFacetCardinalityMetricEnabled()) {
        return 0;
      }
      if (this.closed) {
        return 0;
      }
      try {
        LuceneIndexSearcher searcher = this.searcherManager.acquire();
        try {
          return searcher
              .getFacetsState()
              .map(
                  state ->
                      state.getPrefixToOrdRange().values().stream()
                          // get cardinality of each field using the range of ordinal numbers
                          // representing the unique values for a facet field
                          .mapToInt(ordRange -> ordRange.end() - ordRange.start() + 1)
                          .max()
                          .orElse(0))
              .orElse(0);
        } finally {
          this.searcherManager.release(searcher);
        }
      } catch (IOException e) {
        FLOGGER.atWarning().atMostEvery(5, TimeUnit.MINUTES).withCause(e).log(
            "IOException while computing max facet cardinality, returning 0");
        return 0;
      }
    }
  }

  /**
   * Snapshot of this partition's token-facets ordinal-map cache. Acquires the live searcher once so
   * callers can read heap, entries, and hit/miss/eviction without five separate acquires. Returns
   * {@link TokenFacetsStateCache.Snapshot#EMPTY} when the cache is disabled or the reader is
   * closed.
   */
  @Override
  public TokenFacetsStateCache.Snapshot getTokenFacetsStateCacheSnapshot() {
    try (LockGuard ignored = LockGuard.with(this.shutdownSharedLock)) {
      if (this.closed) {
        return TokenFacetsStateCache.Snapshot.EMPTY;
      }
      try {
        LuceneIndexSearcher searcher = this.searcherManager.acquire();
        try {
          return searcher
              .getTokenFacetsStateCache()
              .map(TokenFacetsStateCache::snapshot)
              .orElse(TokenFacetsStateCache.Snapshot.EMPTY);
        } finally {
          this.searcherManager.release(searcher);
        }
      } catch (IOException e) {
        FLOGGER.atWarning().atMostEvery(5, TimeUnit.MINUTES).withCause(e).log(
            "IOException while reading token facets state cache metrics, returning empty snapshot");
        return TokenFacetsStateCache.Snapshot.EMPTY;
      }
    }
  }

  private static List<Integer> aggregationSortDirections(SortSpec sortSpec) {
    return sortSpec.getSortFields().stream()
        .map(sortField -> sortField.options().order().intValue)
        .toList();
  }
}
