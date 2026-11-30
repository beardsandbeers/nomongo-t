package com.xgen.mongot.standalone.server;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.standalone.config.StandaloneConfig;
import com.xgen.mongot.standalone.metrics.StandaloneMetrics;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.jetbrains.annotations.Nullable;

/** Bounded work on dedicated workers; synchronous indexing does not occupy Netty threads. */
final class RpcDispatcher implements AutoCloseable {
  static final int CURSOR_KILL_SLOTS = 8;

  private static final class Workers {
    final ThreadPoolExecutor executor;
    final Semaphore requests;
    final AtomicLong bytes = new AtomicLong();
    final long maxBytes;
    final int maxRequests;

    Workers(String name, int threads, int maxRequests, long maxBytes) {
      this.maxBytes = maxBytes;
      this.maxRequests = maxRequests;
      this.requests = new Semaphore(maxRequests);
      this.executor =
          new ThreadPoolExecutor(
              threads,
              threads,
              0,
              TimeUnit.MILLISECONDS,
              new ArrayBlockingQueue<>(maxRequests),
              Thread.ofPlatform().name(name, 0).factory(),
              new ThreadPoolExecutor.AbortPolicy());
    }

    int inFlight() {
      return this.maxRequests - this.requests.availablePermits();
    }
  }

  private final Workers work;
  private final Workers cursorKills;
  private final StandaloneMetrics metrics;

  RpcDispatcher(StandaloneConfig config, StandaloneMetrics metrics) {
    this.metrics = metrics;
    this.work =
        new Workers(
            "standalone-rpc-",
            Math.min(8, config.maxInFlightRequests()),
            config.maxInFlightRequests(),
            config.maxInFlightBytes());
    // A kill must be able to reach the page that holds the last worker or admission permit.
    this.cursorKills =
        new Workers(
            "standalone-cursor-kill-",
            1,
            CURSOR_KILL_SLOTS,
            Math.min(config.maxInFlightBytes(), 64L << 10));
    metrics.gauge("rpc.inflight", this, RpcDispatcher::inFlightRequests);
    metrics.gauge("rpc.bytes", this, d -> d.work.bytes.get() + d.cursorKills.bytes.get());
    metrics.gauge(
        "rpc.queued",
        this,
        d -> d.work.executor.getQueue().size() + d.cursorKills.executor.getQueue().size());
  }

  int inFlightRequests() {
    return this.work.inFlight() + this.cursorKills.inFlight();
  }

  <T> void killCursor(long size, StreamObserver<T> observer, Supplier<T> action) {
    async(
        this.cursorKills,
        size,
        observer,
        () -> CompletableFuture.completedFuture(action.get()),
        unused -> {});
  }

  <T> void unary(long size, StreamObserver<T> observer, Supplier<T> action) {
    async(size, observer, () -> CompletableFuture.completedFuture(action.get()));
  }

  <T> void unary(long size, StreamObserver<T> observer, Supplier<T> action, Consumer<T> abandoned) {
    async(
        this.work,
        size,
        observer,
        () -> CompletableFuture.completedFuture(action.get()),
        abandoned);
  }

  <T> void async(long size, StreamObserver<T> observer, Supplier<CompletableFuture<T>> action) {
    async(this.work, size, observer, action, unused -> {});
  }

  private <T> void async(
      Workers workers,
      long size,
      StreamObserver<T> observer,
      Supplier<CompletableFuture<T>> action,
      Consumer<T> abandoned) {
    long started = System.nanoTime();
    String operation = StandaloneAuthInterceptor.operation();
    if (size > workers.maxBytes || !workers.requests.tryAcquire()) {
      this.metrics.count("rpc.rejected", 1, "stage", "requests");
      observer.onError(
          Status.RESOURCE_EXHAUSTED
              .withDescription("RPC admission capacity is full")
              .asRuntimeException());
      return;
    }
    if (workers.bytes.addAndGet(size) > workers.maxBytes) {
      this.metrics.count("rpc.rejected", 1, "stage", "bytes");
      workers.bytes.addAndGet(-size);
      workers.requests.release();
      observer.onError(
          Status.RESOURCE_EXHAUSTED
              .withDescription("RPC byte capacity is full")
              .asRuntimeException());
      return;
    }
    var context = Context.current();
    var completed = new AtomicBoolean();
    BiConsumer<@Nullable T, @Nullable Throwable> finish =
        (value, error) -> {
          if (!completed.compareAndSet(false, true)) {
            return;
          }
          try {
            if (context.isCancelled()) {
              if (value != null) {
                abandoned.accept(value);
              }
              observer.onError(
                  Optional.ofNullable(Contexts.statusFromCancelled(context))
                      .orElse(Status.CANCELLED)
                      .asRuntimeException());
            } else if (error != null) {
              observer.onError(status(error).asRuntimeException());
            } else {
              observer.onNext(Objects.requireNonNull(value));
              observer.onCompleted();
            }
          } catch (RuntimeException deliveryFailure) {
            if (value != null) {
              abandoned.accept(value);
            }
            throw deliveryFailure;
          } finally {
            String status =
                context.isCancelled()
                    ? Optional.ofNullable(Contexts.statusFromCancelled(context))
                        .orElse(Status.CANCELLED)
                        .getCode()
                        .name()
                    : error == null ? "OK" : status(error).getCode().name();
            this.metrics.elapsed("rpc.duration", started, "operation", operation, "status", status);
            this.metrics.count("rpc.completed", 1, "operation", operation, "status", status);
            workers.bytes.addAndGet(-size);
            workers.requests.release();
          }
        };
    try {
      workers.executor.execute(
          context.wrap(
              () -> {
                try {
                  if (context.isCancelled()) {
                    finish.accept(null, Status.CANCELLED.asRuntimeException());
                    return;
                  }
                  var future = action.get();
                  long waitStarted = System.nanoTime();
                  future.whenComplete(
                      (ignored, error) ->
                          this.metrics.elapsed(
                              "rpc.async.wait", waitStarted, "operation", operation));
                  future.whenComplete(finish);

                } catch (RuntimeException e) {
                  finish.accept(null, e);
                }
              }));
    } catch (RejectedExecutionException e) {
      finish.accept(
          null,
          Status.RESOURCE_EXHAUSTED
              .withDescription("RPC worker queue is full")
              .asRuntimeException());
    }
  }

  private static Status status(Throwable error) {
    @Var Throwable cause = error;
    while ((cause instanceof CompletionException || cause instanceof ExecutionException)
        && cause.getCause() != null) {
      cause = cause.getCause();
    }
    if (cause instanceof StatusRuntimeException exception) {
      return exception.getStatus();
    }
    if (cause instanceof IllegalArgumentException) {
      return Status.INVALID_ARGUMENT.withDescription(cause.getMessage());
    }
    return Status.INTERNAL.withDescription("Standalone request failed").withCause(cause);
  }

  @Override
  public void close() throws InterruptedException {
    this.work.executor.shutdown();
    this.cursorKills.executor.shutdown();
    try {
      awaitTermination(this.work.executor);
    } finally {
      awaitTermination(this.cursorKills.executor);
    }
  }

  private static void awaitTermination(ThreadPoolExecutor executor) throws InterruptedException {
    if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
      executor.shutdownNow();
      if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Standalone RPC workers did not stop");
      }
    }
  }
}
