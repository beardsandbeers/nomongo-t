package com.xgen.mongot.standalone.server;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.xgen.mongot.standalone.config.StandaloneConfig;
import com.xgen.mongot.standalone.metrics.StandaloneMetrics;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.Test;

public class RpcDispatcherTest {
  @Test
  public void unary_expiredContext_skipsWorkBeforeDispatch() throws Exception {
    var config = StandaloneConfig.development(Path.of("unused"), 0);
    var called = new AtomicBoolean();
    var response = new Response<String>();
    try (var dispatcher = new RpcDispatcher(config, StandaloneMetrics.disabled());
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var expired = Context.current().withDeadlineAfter(0, TimeUnit.NANOSECONDS, scheduler)) {
      expired.run(
          () ->
              dispatcher.unary(
                  1,
                  response,
                  () -> {
                    called.set(true);
                    return "unexpected";
                  }));
      var error =
          assertThrows(ExecutionException.class, () -> response.result.get(5, TimeUnit.SECONDS));
      assertThat(Status.fromThrowable(error.getCause()).getCode())
          .isEqualTo(Status.Code.DEADLINE_EXCEEDED);
      assertThat(called.get()).isFalse();
    }
  }

  @Test
  public void async_cancelledClient_holdsAdmissionUntilWriterDrains() throws Exception {
    var base = StandaloneConfig.development(Path.of("unused"), 0);
    var config =
        new StandaloneConfig(
            base.dataPath(),
            base.address(),
            base.documentLimits(),
            1,
            base.maxInFlightBytes(),
            base.minFreeDiskBytes(),
            base.commitInterval(),
            base.refreshInterval(),
            base.maxRpcDuration(),
            base.tls(),
            base.principals());
    var pending = new CompletableFuture<String>();
    var started = new CountDownLatch(1);
    var first = new Response<String>();
    var rejected = new Response<String>();
    try (var dispatcher = new RpcDispatcher(config, StandaloneMetrics.disabled());
        var context = Context.current().withCancellation()) {
      context.run(
          () ->
              dispatcher.async(
                  1,
                  first,
                  () -> {
                    started.countDown();
                    return pending;
                  }));
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

      context.cancel(null);
      dispatcher.async(1, rejected, () -> CompletableFuture.completedFuture("too soon"));

      assertThat(pending.isCancelled()).isFalse();
      var capacity =
          assertThrows(ExecutionException.class, () -> rejected.result.get(5, TimeUnit.SECONDS));
      assertThat(((StatusRuntimeException) capacity.getCause()).getStatus().getCode())
          .isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      pending.complete("drained");
      var cancelled =
          assertThrows(ExecutionException.class, () -> first.result.get(5, TimeUnit.SECONDS));
      assertThat(((StatusRuntimeException) cancelled.getCause()).getStatus().getCode())
          .isEqualTo(Status.Code.CANCELLED);
      awaitAdmissionRelease(dispatcher);
      var next = new Response<String>();
      dispatcher.async(1, next, () -> CompletableFuture.completedFuture("accepted"));
      assertThat(next.result.get(5, TimeUnit.SECONDS)).isEqualTo("accepted");
    } finally {
      pending.complete("cleanup");
    }
  }

  @Test
  public void killCursor_fullKillByteBudget_preservesQueryAdmission() throws Exception {
    assertBoundedKillAdmission(64L << 10, 1);
  }

  @Test
  public void killCursor_fullKillRequestBudget_preservesQueryAdmission() throws Exception {
    assertBoundedKillAdmission(1, 8);
  }

  private static void assertBoundedKillAdmission(long size, int count) throws Exception {
    var base = StandaloneConfig.development(Path.of("unused"), 0);
    var release = new CompletableFuture<String>();
    var accepted = new ArrayList<Response<String>>();
    try (var dispatcher = new RpcDispatcher(base, StandaloneMetrics.disabled())) {
      try {
        for (int i = 0; i < count; i++) {
          var response = new Response<String>();
          dispatcher.killCursor(size, response, () -> release);
          accepted.add(response);
        }
        var excess = new Response<String>();
        dispatcher.killCursor(1, excess, () -> CompletableFuture.completedFuture("over quota"));
        var error =
            assertThrows(ExecutionException.class, () -> excess.result.get(5, TimeUnit.SECONDS));
        assertThat(Status.fromThrowable(error.getCause()).getCode())
            .isEqualTo(Status.Code.RESOURCE_EXHAUSTED);

        var query = new Response<String>();
        dispatcher.unary(base.maxInFlightBytes(), query, () -> "page");
        assertThat(query.result.get(5, TimeUnit.SECONDS)).isEqualTo("page");
      } finally {
        release.complete("closed");
      }
      for (var response : accepted) {
        assertThat(response.result.get(5, TimeUnit.SECONDS)).isEqualTo("closed");
      }
      awaitAdmissionRelease(dispatcher);
      var next = new Response<String>();
      dispatcher.killCursor(size, next, () -> CompletableFuture.completedFuture("reused"));
      assertThat(next.result.get(5, TimeUnit.SECONDS)).isEqualTo("reused");
    }
  }

  // A response observer completes before the dispatcher's finally block releases admission.
  static void awaitAdmissionRelease(RpcDispatcher dispatcher) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (dispatcher.inFlightRequests() != 0 && System.nanoTime() < deadline) {
      Thread.sleep(1);
    }
    assertThat(dispatcher.inFlightRequests()).isEqualTo(0);
  }

  private static final class Response<T> implements StreamObserver<T> {
    private final CompletableFuture<T> result = new CompletableFuture<>();

    @Override
    public void onNext(T value) {
      this.result.complete(value);
    }

    @Override
    public void onError(Throwable error) {
      this.result.completeExceptionally(error);
    }

    @Override
    public void onCompleted() {}
  }
}
