package com.xgen.mongot.standalone.server;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.xgen.mongot.standalone.catalog.LocalIndexCatalog;
import com.xgen.mongot.standalone.config.StandaloneConfig;
import com.xgen.mongot.standalone.grpc.GetStatusRequest;
import com.xgen.mongot.standalone.grpc.KillCursorRequest;
import com.xgen.mongot.standalone.grpc.KillCursorResponse;
import com.xgen.mongot.standalone.grpc.OperationsServiceGrpc;
import com.xgen.mongot.standalone.grpc.QueryServiceGrpc;
import com.xgen.mongot.standalone.grpc.ServiceStatus;
import com.xgen.mongot.standalone.metrics.StandaloneMetrics;
import io.grpc.Attributes;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.Status;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.net.ssl.SSLSession;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class StandaloneAuthInterceptorTest {
  @Test
  @SuppressWarnings("unchecked")
  public void interceptCall_terminalCallbacksAndSetupFailure_restoreTransportCapacity()
      throws Exception {
    var config = StandaloneConfig.development(Path.of("unused"), 0);
    var interceptor = new StandaloneAuthInterceptor(config, StandaloneMetrics.disabled());
    var field = StandaloneAuthInterceptor.class.getDeclaredField("transportCalls");
    field.setAccessible(true);
    var permits = (Semaphore) field.get(interceptor);
    int initial = permits.availablePermits();
    ServerCall<GetStatusRequest, ServiceStatus> call = mock(ServerCall.class);
    when(call.getMethodDescriptor()).thenReturn(OperationsServiceGrpc.getGetStatusMethod());
    var listener =
        interceptor.interceptCall(
            call, new Metadata(), (accepted, headers) -> new ServerCall.Listener<>() {});
    assertThat(permits.availablePermits()).isEqualTo(initial - 1);

    var start = new CountDownLatch(1);
    try (var callbacks = Executors.newSingleThreadExecutor()) {
      var cancel =
          callbacks.submit(
              () -> {
                assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                listener.onCancel();
                return null;
              });
      start.countDown();
      listener.onComplete();
      cancel.get(5, TimeUnit.SECONDS);
    }
    assertThat(permits.availablePermits()).isEqualTo(initial);

    assertThrows(
        IllegalStateException.class,
        () ->
            interceptor.interceptCall(
                call,
                new Metadata(),
                (accepted, headers) -> {
                  throw new IllegalStateException("handler setup failed");
                }));
    assertThat(permits.availablePermits()).isEqualTo(initial);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void interceptCall_allOrdinaryCallsOccupied_admitsBoundedCursorKills() {
    var config = StandaloneConfig.development(Path.of("unused"), 0);
    var interceptor = new StandaloneAuthInterceptor(config, StandaloneMetrics.disabled());
    ServerCall<GetStatusRequest, ServiceStatus> ordinary = mock(ServerCall.class);
    when(ordinary.getMethodDescriptor()).thenReturn(OperationsServiceGrpc.getGetStatusMethod());
    ServerCall<KillCursorRequest, KillCursorResponse> kill = mock(ServerCall.class);
    when(kill.getMethodDescriptor()).thenReturn(QueryServiceGrpc.getKillCursorMethod());
    var listeners = new ArrayList<ServerCall.Listener<?>>();
    try {
      for (int i = 0;
          i < config.maxInFlightRequests() + StandaloneAuthInterceptor.TRANSPORT_HEADROOM;
          i++) {
        listeners.add(
            interceptor.interceptCall(
                ordinary, new Metadata(), (call, headers) -> new ServerCall.Listener<>() {}));
      }
      var status = ArgumentCaptor.forClass(Status.class);
      interceptor.interceptCall(
          ordinary,
          new Metadata(),
          (call, headers) -> {
            throw new AssertionError("ordinary calls are full");
          });
      verify(ordinary).close(status.capture(), any());
      assertThat(status.getValue().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);

      for (int i = 0; i < RpcDispatcher.CURSOR_KILL_SLOTS; i++) {
        listeners.add(
            interceptor.interceptCall(
                kill, new Metadata(), (call, headers) -> new ServerCall.Listener<>() {}));
      }
      verify(kill, never()).close(any(), any());
      interceptor.interceptCall(
          kill,
          new Metadata(),
          (call, headers) -> {
            throw new AssertionError("kill calls are full");
          });
      verify(kill).close(status.capture(), any());
      assertThat(status.getValue().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    } finally {
      listeners.forEach(ServerCall.Listener::onComplete);
    }
    var reused = new AtomicBoolean();
    interceptor
        .interceptCall(
            kill,
            new Metadata(),
            (call, headers) -> {
              reused.set(true);
              return new ServerCall.Listener<>() {};
            })
        .onComplete();
    assertThat(reused.get()).isTrue();
  }

  @Test
  public void interceptCall_sharedRemotePlaintext_deniesApiWithoutChangingListener() {
    assertThat(authenticate("192.0.2.10", false, false)).isEqualTo(Status.Code.UNAUTHENTICATED);
  }

  @Test
  public void interceptCall_sharedRemoteTlsWithoutPrincipals_deniesApi() {
    assertThat(authenticate("192.0.2.10", true, false)).isEqualTo(Status.Code.UNAUTHENTICATED);
  }

  @Test
  public void interceptCall_sharedRemotePlaintextWithBearer_deniesApi() {
    assertThat(authenticate("192.0.2.10", false, true)).isEqualTo(Status.Code.UNAUTHENTICATED);
  }

  @Test
  public void interceptCall_sharedRemoteTlsWithBearer_allowsApi() {
    assertThat(authenticate("192.0.2.10", true, true)).isEqualTo(Status.Code.OK);
  }

  @Test
  public void interceptCall_sharedLoopbackWithoutPrincipals_preservesLocalAccess() {
    assertThat(authenticate("127.0.0.1", false, false)).isEqualTo(Status.Code.OK);
  }

  @SuppressWarnings("unchecked")
  private static Status.Code authenticate(String peer, boolean tls, boolean authenticated) {
    var meters = new SimpleMeterRegistry();
    try {
      String token = "test-token-" + "x".repeat(32);
      var principal =
          new StandaloneConfig.Principal(
              "test",
              LocalIndexCatalog.digest(token.getBytes(StandardCharsets.US_ASCII)),
              Set.of(StandaloneConfig.Role.CATALOG),
              Set.of("*"));
      var config =
          new StandaloneConfig(
              Path.of("unused"),
              new InetSocketAddress("0.0.0.0", 27028),
              StandaloneConfig.Limits.defaults(),
              4,
              67108864,
              0,
              Duration.ofSeconds(1),
              Duration.ofSeconds(1),
              Duration.ofSeconds(30),
              Optional.empty(),
              authenticated ? List.of(principal) : List.of(),
              true);
      var attributes =
          Attributes.newBuilder()
              .set(Grpc.TRANSPORT_ATTR_REMOTE_ADDR, new InetSocketAddress(peer, 12345));
      if (tls) {
        attributes.set(Grpc.TRANSPORT_ATTR_SSL_SESSION, mock(SSLSession.class));
      }
      ServerCall<GetStatusRequest, ServiceStatus> call = mock(ServerCall.class);
      when(call.getAttributes()).thenReturn(attributes.build());
      when(call.getMethodDescriptor()).thenReturn(OperationsServiceGrpc.getGetStatusMethod());
      ServerCallHandler<GetStatusRequest, ServiceStatus> next = mock(ServerCallHandler.class);
      when(next.startCall(any(), any())).thenReturn(new ServerCall.Listener<>() {});
      var metadata = new Metadata();
      if (authenticated) {
        metadata.put(
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), "Bearer " + token);
      }
      var interceptor = new StandaloneAuthInterceptor(config, new StandaloneMetrics(meters));
      var listener = interceptor.interceptCall(call, metadata, next);
      if (tls && authenticated || peer.equals("127.0.0.1")) {
        verify(next).startCall(any(), any());
        listener.onComplete();
        return Status.Code.OK;
      }
      verify(next, never()).startCall(any(), any());
      var status = ArgumentCaptor.forClass(Status.class);
      verify(call).close(status.capture(), any());
      return status.getValue().getCode();
    } finally {
      meters.close();
    }
  }
}
