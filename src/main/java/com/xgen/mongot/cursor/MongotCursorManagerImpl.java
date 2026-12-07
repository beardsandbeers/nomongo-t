package com.xgen.mongot.cursor;

import static com.xgen.mongot.util.Check.checkState;

import com.xgen.mongot.catalog.IndexCatalog;
import com.xgen.mongot.catalog.InitializedIndexCatalog;
import com.xgen.mongot.cursor.batch.BatchCursorOptions;
import com.xgen.mongot.cursor.batch.QueryCursorOptions;
import com.xgen.mongot.index.IndexUnavailableException;
import com.xgen.mongot.index.InitializedIndex;
import com.xgen.mongot.index.ReaderClosedException;
import com.xgen.mongot.index.SearchResultTooLargeException;
import com.xgen.mongot.index.lucene.explain.tracing.ExplainQueryState;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.Query;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.version.GenerationId;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.searchenvoy.grpc.SearchEnvoyMetadata;
import com.xgen.mongot.util.Bytes;
import com.xgen.mongot.util.Crash;
import com.xgen.mongot.util.concurrent.Executors;
import com.xgen.mongot.util.concurrent.LockGuard;
import com.xgen.mongot.util.concurrent.NamedExecutorService;
import com.xgen.mongot.util.concurrent.NamedScheduledExecutorService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MongotCursorManagerImpl implements MongotCursorManager {
  private final java.util.Set<Long> directCursorIds =
      java.util.concurrent.ConcurrentHashMap.newKeySet();

  /** Origin marker for transport facades; engine lifecycle retains privileged cursor cleanup. */
  public boolean isDirectCursor(long cursorId) {
    return this.directCursorIds.contains(cursorId);
  }

  private static final Logger LOG = LoggerFactory.getLogger(MongotCursorManagerImpl.class);

  private final ReentrantReadWriteLock reentrantReadWriteLock = new ReentrantReadWriteLock(true);
  private final Lock sharedLock = this.reentrantReadWriteLock.readLock();
  private final Lock exclusiveLock = this.reentrantReadWriteLock.writeLock();

  /** NOTE: Insertions to this hash map must be done atomically using computeIfAbsent. */
  private final ConcurrentHashMap<GenerationId, IndexCursorManager> indexManagers;

  private record CursorRegistration(IndexCursorManager manager, OptionalLong sibling) {
    CursorRegistration(IndexCursorManager manager) {
      this(manager, OptionalLong.empty());
    }
  }

  private final ConcurrentHashMap<Long, CursorRegistration> cursorToIndex;
  // Opens on a generation can run concurrently. Retirement waits for their IDs to be published
  // without taking the process-wide write lock or blocking pages on unrelated indexes.
  private final ConcurrentHashMap<GenerationId, Registration> registrations =
      new ConcurrentHashMap<>();
  // Shared by concurrent retirement callers until all producers have released their readers.
  private final ConcurrentHashMap<GenerationId, CompletableFuture<Void>> retiring =
      new ConcurrentHashMap<>();
  private volatile boolean shutdownRequested;

  private java.util.function.Predicate<org.bson.types.ObjectId> namespaceAccess = id -> true;

  /**
   * Optional composition-time scope for native namespace lookups; direct generation access is
   * separate.
   */
  public void restrictNamespaceLookup(java.util.function.Predicate<org.bson.types.ObjectId> scope) {
    this.namespaceAccess = java.util.Objects.requireNonNull(scope);
  }

  private final IndexCatalog indexCatalog;
  private final InitializedIndexCatalog initializedIndexCatalog;
  private final CursorFactory cursorFactory;

  /** Used to produce empty cursors when querying indexes that do not exist in the catalog. */
  private final NullIndexCursorManager nullIndexManager;

  private final NamedExecutorService idleCursorKiller;
  private final MetricsFactory metrics;

  private boolean closed;
  private static final long REPORT_LONG_LIVED_CURSOR_RATE_S = 300;
  private static final Duration LONG_LIVED_CURSOR_DURATION = Duration.ofHours(2);
  private static final int REPORTED_LONG_LIVED_CURSORS_SIZE = 5;

  /** Used for testing only, use fromConfig instead. */
  MongotCursorManagerImpl(
      IndexCatalog indexCatalog,
      InitializedIndexCatalog initializedIndexCatalog,
      NamedScheduledExecutorService idleCursorKiller,
      MetricsFactory metrics,
      CursorIdSupplier cursorIdSupplier) {
    this.indexManagers = new ConcurrentHashMap<>();
    this.cursorToIndex = new ConcurrentHashMap<>();

    this.indexCatalog = indexCatalog;
    this.initializedIndexCatalog = initializedIndexCatalog;
    this.cursorFactory = new CursorFactory(cursorIdSupplier);
    this.nullIndexManager = new NullIndexCursorManager(this.cursorFactory);

    this.idleCursorKiller = idleCursorKiller;
    this.metrics = metrics;
    metrics.objectValueGauge("trackedCursors", this.cursorToIndex, ConcurrentHashMap::size);
    this.closed = false;
  }

  /**
   * Constructs a new MongotCursorManagerImpl.
   *
   * <p>MongotCursorManagerImpl does not take ownership of the IndexCatalog, and cannot modify it.
   */
  public static MongotCursorManagerImpl fromConfig(
      CursorConfig config,
      MeterRegistry meterRegistry,
      IndexCatalog indexCatalog,
      InitializedIndexCatalog initializedIndexCatalog) {
    MetricsFactory metrics = new MetricsFactory("cursorManager", meterRegistry);
    NamedScheduledExecutorService executor =
        Executors.singleThreadScheduledExecutor("idle-cursor-killer", meterRegistry);

    var cursorIdSupplier = CursorIdSupplier.fromRange(config.cursorIdRange);

    MongotCursorManagerImpl manager =
        new MongotCursorManagerImpl(
            indexCatalog, initializedIndexCatalog, executor, metrics, cursorIdSupplier);

    executor.scheduleAtFixedRate(
        () ->
            Crash.because("failed to kill idle cursors")
                .ifThrows(() -> manager.killIdleCursors(config.cursorIdleTime)),
        config.idleCursorHandlingRate.toMillis(),
        config.idleCursorHandlingRate.toMillis(),
        TimeUnit.MILLISECONDS);

    executor.scheduleAtFixedRate(
        manager::reportLongLivedCursors,
        REPORT_LONG_LIVED_CURSOR_RATE_S,
        REPORT_LONG_LIVED_CURSOR_RATE_S,
        TimeUnit.SECONDS);

    return manager;
  }

  @Override
  public SearchCursorInfo newCursor(
      String databaseName,
      String collectionName,
      UUID collectionUuid,
      Optional<String> viewName,
      CursorQuery cursorQuery,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<SearchEnvoyMetadata> searchEnvoyMetadata)
      throws IOException,
          InvalidQueryException,
          IndexUnavailableException,
          InterruptedException,
          ReaderClosedException {
    try (var ignored = LockGuard.with(this.sharedLock);
        var registration = new RegistrationLock()) {
      ensureOpen("newCursor");
      var manager =
          resolveIndexManager(
              registration,
              databaseName,
              collectionName,
              collectionUuid,
              viewName,
              cursorQuery.getQuery(),
              searchEnvoyMetadata);
      var cursor =
          manager.createCursor(
              NamespaceBuilder.build(databaseName, collectionName, viewName),
              cursorQuery,
              queryCursorOptions,
              queryOptimizationFlags);
      this.cursorToIndex.put(cursor.cursorId, new CursorRegistration(manager));
      return cursor;
    }
  }

  /** Creates a cursor pinned to a specific live generation, failing if a swap/drop changed it. */
  public SearchCursorInfo newCursor(
      GenerationId generationId,
      CursorQuery cursorQuery,
      QueryCursorOptions options,
      QueryOptimizationFlags optimizationFlags)
      throws IOException,
          InvalidQueryException,
          IndexUnavailableException,
          InterruptedException,
          ReaderClosedException {
    try (var ignored = LockGuard.with(this.sharedLock);
        var registration = new RegistrationLock()) {
      ensureOpen("newCursor");
      registration.acquire(generationId, false);
      var generation =
          this.indexCatalog
              .getIndexById(generationId.indexId)
              .filter(index -> index.getGenerationId().equals(generationId))
              .orElseThrow(
                  () -> new IndexUnavailableException("Requested generation is no longer live"));
      var index =
          this.initializedIndexCatalog
              .getIndex(generationId)
              .orElseThrow(
                  () -> new IndexUnavailableException("Requested generation is not initialized"));
      if (!cursorQuery.getQuery().index().equals(generation.getDefinition().getName())) {
        throw new IllegalArgumentException(
            "Query index name does not match the requested generation");
      }
      var manager = managerFor(generationId, index);
      var definition = generation.getDefinition();
      var cursor =
          manager.createCursor(
              NamespaceBuilder.build(
                  definition.getDatabase(),
                  definition.getLastObservedCollectionName(),
                  definition.getView().map(view -> view.getName())),
              cursorQuery,
              options,
              optimizationFlags);
      this.directCursorIds.add(cursor.cursorId);
      this.cursorToIndex.put(cursor.cursorId, new CursorRegistration(manager));
      return cursor;
    }
  }

  /** Creates a direct empty cursor after a transport has resolved a missing index. */
  public SearchCursorInfo newEmptyCursor(String namespace) {
    try (var ignored = LockGuard.with(this.sharedLock)) {
      ensureOpen("newEmptyCursor");
      var cursor = this.nullIndexManager.createEmptyCursor(namespace);
      this.directCursorIds.add(cursor.cursorId);
      this.cursorToIndex.put(cursor.cursorId, new CursorRegistration(this.nullIndexManager));
      return cursor;
    }
  }

  @Override
  public IntermediateSearchCursorInfo newIntermediateCursors(
      String databaseName,
      String collectionName,
      UUID collectionUuid,
      Optional<String> viewName,
      SearchQuery query,
      int intermediateVersion,
      QueryCursorOptions queryCursorOptions,
      QueryOptimizationFlags queryOptimizationFlags,
      Optional<SearchEnvoyMetadata> searchEnvoyMetadata)
      throws IOException, InvalidQueryException, IndexUnavailableException, InterruptedException {
    try (var ignored = LockGuard.with(this.sharedLock);
        var registration = new RegistrationLock()) {
      ensureOpen("newCursor");
      var manager =
          resolveIndexManager(
              registration,
              databaseName,
              collectionName,
              collectionUuid,
              viewName,
              query,
              searchEnvoyMetadata);
      var cursors =
          manager.createIntermediateCursors(
              NamespaceBuilder.build(databaseName, collectionName, viewName),
              query,
              intermediateVersion,
              queryCursorOptions,
              queryOptimizationFlags);
      this.cursorToIndex.put(
          cursors.searchCursorId,
          new CursorRegistration(manager, OptionalLong.of(cursors.metaCursorId)));
      this.cursorToIndex.put(
          cursors.metaCursorId,
          new CursorRegistration(manager, OptionalLong.of(cursors.searchCursorId)));
      return cursors;
    }
  }

  @Override
  public MongotCursorResultInfo getNextBatch(
      long cursorId, Bytes resultsSizeLimit, BatchCursorOptions queryCursorOptions)
      throws MongotCursorNotFoundException, IOException {
    var registration = lookupOpenCursor(cursorId, "getNextBatch");
    var indexManager = registration.manager();
    MongotCursorResultInfo batch;
    try {
      batch = indexManager.getNextBatch(cursorId, resultsSizeLimit, queryCursorOptions);
    } catch (IOException | RuntimeException | Error e) {
      boolean computedFailure = e instanceof ComputedFields.EvaluationException;
      if (computedFailure
          || (queryCursorOptions.hasHardByteLimit() && e instanceof SearchResultTooLargeException)
          || indexManager.shouldCloseOnBatchFailure(cursorId)) {
        closeAfterFailure(cursorId, e);
        if (computedFailure && registration.sibling().isPresent()) {
          closeAfterFailure(registration.sibling().getAsLong(), e);
        }
      }
      throw e;
    }
    checkCursorExhausted(batch, cursorId);
    return batch;
  }

  private void closeAfterFailure(long cursorId, Throwable failure) {
    try {
      killCursor(cursorId);
    } catch (RuntimeException | Error cleanupFailure) {
      failure.addSuppressed(cleanupFailure);
    }
  }

  // The per-index registry and cursor handle concurrent closure. Holding the process registry
  // lock while waiting for the producer would prevent shutdown from signalling that producer.
  private CursorRegistration lookupOpenCursor(long cursorId, String operation)
      throws MongotCursorNotFoundException {
    try (var ignored = LockGuard.with(this.sharedLock)) {
      ensureOpen(operation);
      return Optional.ofNullable(this.cursorToIndex.get(cursorId))
          .orElseThrow(() -> new MongotCursorNotFoundException(cursorId));
    }
  }

  @Override
  public QueryBatchTimerRecorder getIndexQueryBatchTimerRecorder(long cursorId)
      throws MongotCursorNotFoundException {
    try (LockGuard ignored = LockGuard.with(this.sharedLock)) {
      ensureOpen("updateIndexQueryGetMoreStatistics");

      IndexCursorManager indexManager =
          getIndexManager(cursorId).orElseThrow(() -> new MongotCursorNotFoundException(cursorId));

      return indexManager.getQueryBatchTimerRecorder();
    }
  }

  @Override
  public Optional<ExplainQueryState> getExplainQueryState(long cursorId)
      throws MongotCursorNotFoundException {
    return lookupOpenCursor(cursorId, "getExplainQueryState")
        .manager()
        .getExplainQueryState(cursorId);
  }

  /**
   * If any cursors are open, or an explain or search batch is being gathered. In order to ensure
   * that no new cursors are opened after calling this method, the index should be in an unavailable
   * state or removed from the index catalog.
   */
  @Override
  public boolean hasOpenCursors(GenerationId indexGenerationId) {
    return this.getIndexManager(indexGenerationId)
            .map(IndexCursorManager::hasOpenCursors)
            .orElse(false)
        || this.retiring.containsKey(indexGenerationId);
  }

  @Override
  public void killCursor(long cursorId) {
    var registration = this.cursorToIndex.get(cursorId);
    if (registration == null) {
      this.nullIndexManager.killCursor(cursorId);
    } else {
      registration.manager().killCursor(cursorId);
      this.cursorToIndex.remove(cursorId, registration);
    }
    this.directCursorIds.remove(cursorId);
  }

  private void killIdleCursors(Duration cursorIdleTime) {
    Instant now = Instant.now();
    Instant idleSince = now.minus(cursorIdleTime);

    killIdleCursorsSince(idleSince);
  }

  void killIdleCursorsSince(Instant idleSince) {
    try (var ignored = LockGuard.with(this.sharedLock)) {
      ensureOpen("killIdleCursors");
      // invoke on all managers, we rely that managers will perform proper synchronization.
      for (IndexCursorManager manager : this.indexManagers.values()) {
        List<Long> killed = manager.killIdleCursorsSince(idleSince);
        killed.forEach(this.cursorToIndex::remove);
        killed.forEach(this.directCursorIds::remove);
      }
    }
  }

  private void reportLongLivedCursors() {
    try (var ignored = LockGuard.with(this.sharedLock)) {
      ensureOpen("reportLongLivedCursors");
      for (IndexCursorManager manager : this.indexManagers.values()) {
        manager.reportLongLivedCursors(
            LONG_LIVED_CURSOR_DURATION, REPORTED_LONG_LIVED_CURSORS_SIZE);
      }
    }
  }

  /**
   * In order to ensure that no new cursors are opened after this method releases the lock, the
   * index should be in an unavailable state or removed from the index catalog prior to this method.
   */
  @Override
  public void killIndexCursors(GenerationId indexGenerationId) {
    try (var ignored = LockGuard.with(this.sharedLock)) {
      ensureOpen("killIndexCursors");
      var completion = new CompletableFuture<Void>();
      var existing = this.retiring.putIfAbsent(indexGenerationId, completion);
      if (existing != null) {
        existing.join();
        return;
      }
      try {
        // Signal before waiting for opens that already hold the registration lock.
        getIndexManager(indexGenerationId).ifPresent(IndexCursorManager::requestCloseAll);
        IndexCursorManager manager;
        try (var registration = new RegistrationLock()) {
          registration.acquire(indexGenerationId, true);
          manager = this.indexManagers.remove(indexGenerationId);
        }
        if (manager != null) {
          manager.requestCloseAll();
          Collection<Long> killedIds = manager.killAll();
          killedIds.forEach(this.cursorToIndex::remove);
          killedIds.forEach(this.directCursorIds::remove);
        }
        completion.complete(null);
      } catch (RuntimeException | Error failure) {
        completion.completeExceptionally(failure);
        throw failure;
      } finally {
        this.retiring.remove(indexGenerationId, completion);
      }
    }
  }

  @Override
  public void close() {
    LOG.info("Shutting down.");
    this.shutdownRequested = true;
    this.indexManagers.values().forEach(IndexCursorManager::requestCloseAll);
    // we first wait for idleCursorKiller to finish as it requires the manager to be open.
    Executors.shutdownOrFail(this.idleCursorKiller);

    try (var ignored = LockGuard.with(this.exclusiveLock)) {
      var managers = this.indexManagers.values();
      managers.forEach(IndexCursorManager::requestCloseAll);
      managers.forEach(IndexCursorManager::killAll);
      this.nullIndexManager.killAll();

      this.cursorToIndex.clear();
      this.directCursorIds.clear();
      this.metrics.close();

      this.closed = true;
    }
  }

  private void ensureOpen(String methodName) {
    checkState(
        !this.closed, "cannot call %s while %s is closed", methodName, this.getClass().getName());
  }

  private Optional<IndexCursorManager> getIndexManager(long cursorId) {
    return Optional.ofNullable(this.cursorToIndex.get(cursorId)).map(CursorRegistration::manager);
  }

  private Optional<IndexCursorManager> getIndexManager(GenerationId id) {
    return Optional.ofNullable(this.indexManagers.get(id));
  }

  private static final class Registration {
    final ReadWriteLock lock = new ReentrantReadWriteLock();
    // Includes waiters. Updated only by the registrations map's atomic computations.
    int users;
  }

  /** Keeps the resolved generation locked until the caller has published every cursor ID. */
  private final class RegistrationLock implements AutoCloseable {
    private @Nullable GenerationId id;
    private @Nullable Lock lock;

    void acquire(GenerationId id, boolean exclusive) {
      var registration =
          MongotCursorManagerImpl.this.registrations.compute(
              id,
              (unused, existing) -> {
                var current = existing == null ? new Registration() : existing;
                current.users++;
                return current;
              });
      this.id = id;
      this.lock = exclusive ? registration.lock.writeLock() : registration.lock.readLock();
      this.lock.lock();
    }

    @Override
    public void close() {
      if (this.lock != null) {
        this.lock.unlock();
        MongotCursorManagerImpl.this.registrations.computeIfPresent(
            this.id, (unused, current) -> --current.users == 0 ? null : current);
        this.lock = null;
        this.id = null;
      }
    }
  }

  private IndexCursorManager resolveIndexManager(
      RegistrationLock registration,
      String database,
      String collection,
      UUID uuid,
      Optional<String> view,
      Query query,
      Optional<SearchEnvoyMetadata> metadata)
      throws IndexUnavailableException {
    if (metadata.isPresent() && metadata.get().getRoutedFromAnotherShard()) {
      LOG.atTrace()
          .addKeyValue("searchEnvoyMetadata", metadata.get())
          .log("Use NullIndexManager because of SearchEnvoyMetadata");
      return this.nullIndexManager;
    }
    while (true) {
      var candidate =
          this.indexCatalog
              .getIndex(database, uuid, view, query.index())
              .filter(index -> this.namespaceAccess.test(index.getDefinition().getIndexId()));
      if (candidate.isEmpty()) {
        break;
      }
      var generation = candidate.get();
      var id = generation.getGenerationId();
      registration.acquire(id, false);
      // If a swap beat registration, resolve the namespace on its new generation.
      if (this.indexCatalog
          .getIndex(database, uuid, view, query.index())
          .filter(live -> live.getGenerationId().equals(id))
          .isEmpty()) {
        registration.close();
        continue;
      }
      var initialized = this.initializedIndexCatalog.getIndex(id);
      if (initialized.isPresent()) {
        return managerFor(id, initialized.get());
      }
      this.metrics
          .counter(
              "uninitializedIndexCursorRequests",
              Tags.of("indexStatus", generation.getIndex().getStatus().getStatusCode().name()))
          .increment();
      break;
    }
    LOG.atWarn()
        .addKeyValue("databaseName", database)
        .addKeyValue("collectionName", collection)
        .log("No index in catalog");
    return this.nullIndexManager;
  }

  // Called under the registration read lock. Publish the manager before checking for a signal
  // so an open racing the first retirement or shutdown cannot miss cancellation.
  private IndexCursorManager managerFor(GenerationId id, InitializedIndex index)
      throws IndexUnavailableException {
    if (this.retiring.containsKey(id)) {
      throw new IndexUnavailableException("Requested generation is retiring");
    }
    var manager =
        this.indexManagers.computeIfAbsent(
            id, unused -> new IndexCursorManagerImpl(index, this.cursorFactory));
    if (this.shutdownRequested || this.retiring.containsKey(id)) {
      throw new IndexUnavailableException("Requested generation is closing");
    }
    return manager;
  }

  private void checkCursorExhausted(MongotCursorResultInfo batch, long cursorId) {
    if (batch.exhausted) {
      this.cursorToIndex.remove(cursorId);
      this.directCursorIds.remove(cursorId);
      // We do not evacuate empty IndexCursorManagers. However, we do remove them in
      // killIndexCursors so there is no leak.
    }
  }
}
