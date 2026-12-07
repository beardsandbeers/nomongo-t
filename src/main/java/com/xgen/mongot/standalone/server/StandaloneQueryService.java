package com.xgen.mongot.standalone.server;

import com.google.errorprone.annotations.Var;
import com.google.protobuf.ByteString;
import com.xgen.mongot.config.manager.GenerationReadLeases;
import com.xgen.mongot.cursor.CursorQuery;
import com.xgen.mongot.cursor.MongotCursorNotFoundException;
import com.xgen.mongot.cursor.batch.BatchCursorOptions;
import com.xgen.mongot.cursor.batch.QueryCursorOptions;
import com.xgen.mongot.index.SearchResultTooLargeException;
import com.xgen.mongot.index.lucene.explain.explainers.MetadataFeatureExplainer;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.explain.tracing.ExplainTooLargeException;
import com.xgen.mongot.index.query.QueryExecutionContext;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.standalone.StandaloneBson;
import com.xgen.mongot.standalone.grpc.ExplainVerbosity;
import com.xgen.mongot.standalone.grpc.GetMoreRequest;
import com.xgen.mongot.standalone.grpc.KillCursorRequest;
import com.xgen.mongot.standalone.grpc.KillCursorResponse;
import com.xgen.mongot.standalone.grpc.QueryRequest;
import com.xgen.mongot.standalone.grpc.QueryResponse;
import com.xgen.mongot.standalone.grpc.QueryServiceGrpc;
import com.xgen.mongot.standalone.grpc.SearchMetaRequest;
import com.xgen.mongot.standalone.grpc.SearchMetaResponse;
import com.xgen.mongot.standalone.runtime.StandaloneRuntime;
import com.xgen.mongot.util.Bytes;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.mongot.util.concurrent.LockGuard;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import org.bson.BsonDocument;
import org.jetbrains.annotations.Nullable;

/** Public queries using ordinary mongot parsers, readers and snapshot-pinning cursors. */
final class StandaloneQueryService extends QueryServiceGrpc.QueryServiceImplBase
    implements AutoCloseable {
  private static final long IDLE_NANOS = Duration.ofMinutes(2).toNanos();
  private static final Status CURSOR_CANCELLED =
      Status.CANCELLED.withDescription("Cursor was closed");
  private static final Status GENERATION_RETIRED =
      Status.NOT_FOUND.withDescription("Cursor generation was retired");
  private static final Status OPENING_GENERATION_RETIRED =
      Status.UNAVAILABLE.withDescription("Query generation was retired");
  private final StandaloneRuntime runtime;
  private final RpcDispatcher dispatcher;
  private final StandaloneJoinPlanner joinPlanner;
  private final Semaphore capacity = new Semaphore(1024);
  private final ConcurrentHashMap<Long, Lease> leases = new ConcurrentHashMap<>();

  /** A stable callback for producers that retain it across RPCs, including counting workers. */
  private static final class CursorCancellation {
    private volatile @Nullable Status termination;
    private volatile Context context = Context.current();
    private volatile GenerationReadLeases.@Nullable Lease openingReadLease;

    private void activate(Context context) {
      this.context = context;
      check();
    }

    private void check() {
      Status reason = this.termination;
      if (reason != null) {
        throw reason.asRuntimeException();
      }
      var opening = this.openingReadLease;
      if (opening != null && opening.retired()) {
        throw OPENING_GENERATION_RETIRED.asRuntimeException();
      }
      StandaloneJoinPlanner.checkCancellation(this.context);
    }
  }

  private static final class Lease {
    private final String principal;
    private final String index;
    private final String generation;
    private final GenerationReadLeases.Lease readLease;
    private final Optional<StandaloneJoinPlanner.Plan> joinPlan;
    private final CursorCancellation cancellation;
    private final ReentrantLock pageLock = new ReentrantLock();
    // Guarded by cancellation, independently of the lock held by an active page.
    @Nullable private CompletableFuture<Void> cleanup;
    @Nullable private StandaloneQueryBatch pending;
    private volatile long lastAccess = System.nanoTime();

    private Lease(
        String principal,
        String index,
        String generation,
        GenerationReadLeases.Lease readLease,
        Optional<StandaloneJoinPlanner.Plan> joinPlan,
        CursorCancellation cancellation) {
      this.principal = principal;
      this.index = index;
      this.generation = generation;
      this.readLease = readLease;
      this.joinPlan = joinPlan;
      this.cancellation = cancellation;
    }
  }

  StandaloneQueryService(StandaloneRuntime runtime, RpcDispatcher dispatcher) {
    this.runtime = runtime;
    this.dispatcher = dispatcher;
    this.joinPlanner = new StandaloneJoinPlanner(runtime);
  }

  @Override
  public void search(QueryRequest request, StreamObserver<QueryResponse> observer) {
    this.dispatcher.unary(
        request.getSerializedSize(), observer, () -> query(request, false), this::abandoned);
  }

  @Override
  public void searchMeta(SearchMetaRequest request, StreamObserver<SearchMetaResponse> observer) {
    this.dispatcher.unary(
        request.getSerializedSize(),
        observer,
        () -> new StandaloneSearchMeta(this.runtime, this.joinPlanner).execute(request));
  }

  @Override
  public void vectorSearch(QueryRequest request, StreamObserver<QueryResponse> observer) {
    this.dispatcher.unary(
        request.getSerializedSize(), observer, () -> query(request, true), this::abandoned);
  }

  private void abandoned(QueryResponse response) {
    var lease = this.leases.get(response.getCursorId());
    if (lease != null) {
      cancelAndRelease(response.getCursorId(), lease, CURSOR_CANCELLED).join();
    }
  }

  QueryResponse query(QueryRequest request, boolean vector) {
    StandaloneAuthInterceptor.requireIndex(request.getIndexId());
    var generation = this.runtime.reads().resolve(request.getIndexId(), request.getGenerationId());
    String generationId = generation.getGenerationId().uniqueString();
    if (!request.getGenerationId().isEmpty() && !generationId.equals(request.getGenerationId())) {
      throw Status.FAILED_PRECONDITION
          .withDescription("Requested generation is no longer live")
          .asRuntimeException();
    }
    int size = batchSize(request.getBatchSize());
    var verbosity = explainVerbosity(request.getExplainVerbosity());
    boolean plannerOnly =
        verbosity.filter(value -> value == Explain.Verbosity.QUERY_PLANNER).isPresent();
    if (!this.capacity.tryAcquire()) {
      throw Status.RESOURCE_EXHAUSTED
          .withDescription("Open cursor capacity is full")
          .asRuntimeException();
    }
    @Var long cursorId = 0;
    @Var Lease cursorLease = null;
    @Var StandaloneJoinPlanner.Plan joinPlan = null;
    @Var GenerationReadLeases.Lease readLease = null;
    var cancellation = new CursorCancellation();
    try (var unused =
            Explain.setup(verbosity, Optional.of(generation.getDefinition().getNumPartitions()));
        var scope = QueryCancellation.openScope(cancellation::check)) {
      cancellation.check();
      readLease = this.runtime.reads().acquire(generation.getGenerationId());
      // The first page may hold a lease before a cursor ID or invalidation callback exists.
      cancellation.openingReadLease = readLease;
      var definition = readLease.definition();
      Explain.getQueryInfo()
          .map(
              info ->
                  info.getFeatureExplainer(
                      MetadataFeatureExplainer.class, MetadataFeatureExplainer::new))
          .ifPresent(metadata -> metadata.setIndexName(definition.getName()));
      var expression =
          StandaloneBson.document(request.getQueryBson().toByteArray(), 1024 * 1024, 100);
      if (expression.containsKey("index")
          && !expression.getString("index").getValue().equals(definition.getName())) {
        throw Status.INVALID_ARGUMENT
            .withDescription("Query index does not match index_id")
            .asRuntimeException();
      }
      @Var CursorQuery query;
      if (vector) {
        rejectUnusedBindings(request);
        var vectorExpression = new BsonDocument();
        vectorExpression.putAll(expression);
        vectorExpression.put("index", new org.bson.BsonString(definition.getName()));
        var materialized =
            this.runtime.materializeVectorQuery(
                VectorSearchQuery.fromBson(vectorExpression), definition);
        var deadline =
            Optional.ofNullable(Context.current().getDeadline())
                .map(
                    value ->
                        System.currentTimeMillis()
                            + Math.max(0, value.timeRemaining(TimeUnit.MILLISECONDS)));
        // Open-ended traversal checks the active RPC through its QueryCancellation scope,
        // including on pilot workers. An absolute opening deadline would expire every later page.
        query =
            new CursorQuery.Vector(
                materialized,
                materialized.materializedCriteria().isUnboundedStream()
                    ? QueryExecutionContext.empty()
                    : QueryExecutionContext.withDeadline(deadline));
      } else {
        @Var
        var parsed =
            SearchQuery.fromBson(
                expression,
                QueryOptimizationFlags.DEFAULT_OPTIONS,
                this.runtime.searchQueryParseOptions(),
                Optional.of(definition.getName()));
        this.runtime.validateSearchQuery(parsed);
        parsed = this.runtime.materializeSearchQuery(parsed, definition);
        if (StandaloneJoinPlanner.containsJoin(StandaloneJoinPlanner.operator(parsed))) {
          joinPlan =
              this.joinPlanner.prepare(
                  parsed, generation.getGenerationId(), request.getJoinIndexesList());
          query = new CursorQuery.Search(joinPlan.query(), Optional.of(joinPlan.snapshot()));
        } else {
          rejectUnusedBindings(request);
          query = new CursorQuery.Search(parsed);
        }
      }
      if (readLease.retired()) {
        throw OPENING_GENERATION_RETIRED.asRuntimeException();
      }
      com.xgen.mongot.cursor.SearchCursorInfo cursor;
      try (var snapshot =
          query instanceof CursorQuery.Search search && search.snapshot().isEmpty()
              ? this.runtime.acquireQuerySnapshot(
                  readLease, ((SearchQuery) search.query()).concurrent())
              : null) {
        if (snapshot != null) {
          query = new CursorQuery.Search(query.getQuery(), Optional.of(snapshot));
        }
        if (query instanceof CursorQuery.Search search) {
          search.snapshot().orElseThrow().setCancellationCheck(cancellation::check);
        }
        cancellation.check();
        cursor =
            this.runtime
                .cursors()
                .newCursor(
                    generation.getGenerationId(),
                    query,
                    new QueryCursorOptions(Optional.empty(), Optional.of(size), false),
                    QueryOptimizationFlags.DEFAULT_OPTIONS);
        cursorId = cursor.cursorId;
      }
      if (joinPlan != null) {
        joinPlan.verifyDependencies();
      }
      cancellation.check();
      var batch = fetchBatch(cursorId, size, plannerOnly);
      cancellation.check();
      var response =
          batch.take(
              cursorId,
              generationId,
              StandaloneQueryBatch.encode(cursor.metaResults.applyAggregationLimit().toBson()),
              size,
              responseLimit());
      if (joinPlan != null) {
        joinPlan.verifyDependencies();
      }
      if (readLease.retired()) {
        throw OPENING_GENERATION_RETIRED.asRuntimeException();
      }
      if (response.getCursorId() != 0) {
        var lease =
            new Lease(
                StandaloneAuthInterceptor.principal().name(),
                request.getIndexId(),
                generationId,
                readLease,
                Optional.ofNullable(joinPlan),
                cancellation);
        try (var registration = LockGuard.with(lease.pageLock)) {
          lease.pending = batch.hasBufferedHits() ? batch : null;
          this.leases.put(cursorId, lease);
          // Transfer cleanup ownership before callbacks can run or registration can fail.
          // The page lock keeps retirement from closing the plan during registration.
          cursorLease = lease;
          long registeredId = cursorId;
          Runnable retired = () -> cancelAndRelease(registeredId, lease, GENERATION_RETIRED);
          readLease.onInvalidated(retired);
          if (joinPlan != null) {
            joinPlan.onInvalidated(retired);
          }
          if (readLease.retired()) {
            throw OPENING_GENERATION_RETIRED.asRuntimeException();
          }
          if (joinPlan != null) {
            joinPlan.verifyDependencies();
          }
          cancellation.openingReadLease = null;
        }
      }
      return response;
    } catch (Exception e) {
      if (cursorLease != null) {
        release(cursorId, cursorLease);
      }
      throw queryError(e);
    } finally {
      if (cursorLease == null) {
        try {
          if (cursorId != 0) {
            this.runtime.cursors().killCursor(cursorId);
          }
        } finally {
          try {
            if (joinPlan != null) {
              closeJoinPlan(joinPlan);
            }
          } finally {
            if (readLease != null) {
              readLease.close();
            }
            this.capacity.release();
          }
        }
      }
    }
  }

  private static void rejectUnusedBindings(QueryRequest request) {
    if (request.getJoinIndexesCount() != 0) {
      throw Status.INVALID_ARGUMENT
          .withDescription("Join index bindings require a join operator")
          .asRuntimeException();
    }
  }

  @Override
  public void getMore(GetMoreRequest request, StreamObserver<QueryResponse> observer) {
    this.dispatcher.unary(
        request.getSerializedSize(), observer, () -> nextBatch(request), this::abandoned);
  }

  QueryResponse nextBatch(GetMoreRequest request) {
    var lease = authorizedLease(request.getCursorId());
    try (var page = LockGuard.with(lease.pageLock)) {
      try (var scope = QueryCancellation.openScope(lease.cancellation::check)) {
        if (this.leases.get(request.getCursorId()) != lease) {
          throw Status.NOT_FOUND.withDescription("Cursor was closed").asRuntimeException();
        }
        // A search can register after drop's invalidation pass. Check its pinned generation
        // and dependencies before asking the producer for another batch.
        if (lease.readLease.retired()
            || !this.runtime.reads().isGenerationReady(lease.readLease.index().getGenerationId())) {
          throw GENERATION_RETIRED.asRuntimeException();
        }
        lease.joinPlan.ifPresent(StandaloneJoinPlanner.Plan::verifyDependencies);
        lease.cancellation.activate(Context.current());
        lease.joinPlan.ifPresent(plan -> plan.activate(lease.cancellation::check));
        int size = batchSize(request.getBatchSize());
        @Var StandaloneQueryBatch batch = lease.pending;
        if (batch == null) {
          try (var unused =
              Explain.setup(this.runtime.cursors().getExplainQueryState(request.getCursorId()))) {
            batch = fetchBatch(request.getCursorId(), size, false);
          }
        }
        lease.cancellation.check();
        lease.joinPlan.ifPresent(StandaloneJoinPlanner.Plan::verifyDependencies);
        if (lease.readLease.retired()) {
          throw GENERATION_RETIRED.asRuntimeException();
        }
        lease.lastAccess = System.nanoTime();
        var response =
            batch.take(
                request.getCursorId(), lease.generation, ByteString.EMPTY, size, responseLimit());
        lease.pending = batch.hasBufferedHits() ? batch : null;
        if (response.getCursorId() == 0) {
          release(request.getCursorId(), lease);
        }
        return response;
      } catch (Exception e) {
        release(request.getCursorId(), lease);
        throw queryError(e);
      }
    }
  }

  @Override
  public void killCursor(KillCursorRequest request, StreamObserver<KillCursorResponse> observer) {
    this.dispatcher.killCursor(
        request.getSerializedSize(),
        observer,
        () -> {
          var lease = authorizedLease(request.getCursorId());
          return cancelAndRelease(request.getCursorId(), lease, CURSOR_CANCELLED)
              .thenApply(unused -> KillCursorResponse.getDefaultInstance());
        });
  }

  private Lease authorizedLease(long id) {
    var lease = this.leases.get(id);
    if (lease == null
        || !lease.principal.equals(StandaloneAuthInterceptor.principal().name())
        || !StandaloneAuthInterceptor.principal().allows(lease.index)) {
      throw Status.NOT_FOUND
          .withDescription("Cursor does not exist for this principal")
          .asRuntimeException();
    }
    return lease;
  }

  void indexDropped(String indexId) {
    cancelMatching(
        lease ->
            lease.index.equals(indexId)
                || lease.joinPlan.map(plan -> plan.dependsOn(indexId)).orElse(false),
        GENERATION_RETIRED);
  }

  void generationRetired(String generation) {
    cancelMatching(
        lease ->
            lease.generation.equals(generation)
                || lease.joinPlan.map(plan -> plan.dependsOnGeneration(generation)).orElse(false),
        GENERATION_RETIRED);
  }

  private void cancelMatching(Predicate<Lease> matches, Status reason) {
    var pending =
        this.leases.entrySet().stream()
            .filter(entry -> matches.test(entry.getValue()))
            .map(entry -> cancelAndRelease(entry.getKey(), entry.getValue(), reason))
            .toArray(CompletableFuture<?>[]::new);
    CompletableFuture.allOf(pending).join();
  }

  void expireIdle() {
    long cutoff = System.nanoTime() - IDLE_NANOS;
    this.leases.forEach(
        (id, lease) -> {
          if (!lease.pageLock.tryLock()) {
            return;
          }
          try (var ignored = LockGuard.withLocked(lease.pageLock)) {
            if (lease.lastAccess < cutoff
                || lease.readLease.retired()
                || ((lease.pending == null || !lease.pending.engineExhausted())
                    && !this.runtime.cursors().isDirectCursor(id))) {
              release(id, lease);
            }
          }
        });
  }

  private CompletableFuture<Void> cancelAndRelease(long id, Lease lease, Status reason) {
    // A kill worker or generation notification must be free to signal the next cursor even
    // while this producer unwinds. All callers share one cleanup task per admitted lease.
    synchronized (lease.cancellation) {
      if (lease.cleanup == null) {
        lease.cancellation.termination = reason;
        lease.cleanup =
            CompletableFuture.runAsync(() -> release(id, lease), Thread::startVirtualThread);
      }
      return lease.cleanup;
    }
  }

  private void release(long id, Lease lease) {
    try (var ignored = LockGuard.with(lease.pageLock)) {
      if (this.leases.get(id) != lease) {
        return;
      }
      try {
        this.runtime.cursors().killCursor(id);
      } finally {
        try {
          lease.joinPlan.ifPresent(StandaloneQueryService::closeJoinPlan);
        } finally {
          try {
            lease.readLease.close();
          } finally {
            this.leases.remove(id, lease);
            this.capacity.release();
          }
        }
      }
    }
  }

  private static void closeJoinPlan(StandaloneJoinPlanner.Plan plan) {
    try {
      plan.close();
    } catch (IOException e) {
      throw Status.UNAVAILABLE
          .withDescription("Could not release join readers")
          .withCause(e)
          .asRuntimeException();
    }
  }

  private int responseLimit() {
    return this.runtime.config().documentLimits().maxBatchBytes();
  }

  private StandaloneQueryBatch fetchBatch(long cursorId, int size, boolean plannerOnly)
      throws MongotCursorNotFoundException, IOException {
    var batch =
        this.runtime
            .cursors()
            .getNextBatch(
                cursorId,
                Bytes.ofBytes(responseLimit()),
                BatchCursorOptions.withHardByteLimit(size));
    return new StandaloneQueryBatch(batch, plannerOnly);
  }

  private static int batchSize(int requested) {
    if (requested < 0 || requested > 1000) {
      throw Status.INVALID_ARGUMENT
          .withDescription("batch_size must be between 1 and 1000")
          .asRuntimeException();
    }
    return requested == 0 ? 100 : requested;
  }

  static Optional<Explain.Verbosity> explainVerbosity(ExplainVerbosity verbosity) {
    return switch (verbosity) {
      case EXPLAIN_VERBOSITY_UNSPECIFIED -> Optional.empty();
      case EXPLAIN_VERBOSITY_QUERY_PLANNER -> Optional.of(Explain.Verbosity.QUERY_PLANNER);
      case EXPLAIN_VERBOSITY_EXECUTION_STATS -> Optional.of(Explain.Verbosity.EXECUTION_STATS);
      case EXPLAIN_VERBOSITY_ALL_PLANS_EXECUTION ->
          Optional.of(Explain.Verbosity.ALL_PLANS_EXECUTION);
      case UNRECOGNIZED ->
          throw Status.INVALID_ARGUMENT
              .withDescription("Unknown explain_verbosity")
              .asRuntimeException();
    };
  }

  static RuntimeException queryError(Exception e) {
    if (e instanceof io.grpc.StatusRuntimeException status) {
      return status;
    }
    if (e instanceof MongotCursorNotFoundException) {
      return Status.NOT_FOUND
          .withDescription("Cursor expired or its index was dropped")
          .asRuntimeException();
    }
    if (e instanceof ExplainTooLargeException
        || e instanceof SearchResultTooLargeException
        || e instanceof com.xgen.mongot.index.query.VectorStreamResourceLimitException) {
      return Status.RESOURCE_EXHAUSTED.withDescription(e.getMessage()).asRuntimeException();
    }
    if (e instanceof com.xgen.mongot.util.bson.parser.BsonParseException
        || e instanceof com.xgen.mongot.index.query.InvalidQueryException
        || e instanceof com.xgen.mongot.util.regex.RegexLimitExceededException
        || e instanceof org.bson.BsonInvalidOperationException
        || e instanceof IllegalArgumentException) {
      return Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException();
    }
    if (e instanceof InterruptedException) {
      Thread.currentThread().interrupt();
    }
    return Status.UNAVAILABLE
        .withDescription("Local query could not complete")
        .withCause(e)
        .asRuntimeException();
  }

  @Override
  public void close() {
    cancelMatching(lease -> true, CURSOR_CANCELLED);
  }
}
