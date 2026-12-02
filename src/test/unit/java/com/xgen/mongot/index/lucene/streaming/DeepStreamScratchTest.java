package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.xgen.mongot.index.query.VectorStreamResourceLimitException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class DeepStreamScratchTest {
  private static final long QUOTA = 1L << 24;
  @Rule public final TemporaryFolder temp = new TemporaryFolder();

  @Test
  public void close_otherScopeIsWaitingForDiskSpace_releasesOwnFilesAndQuota() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    var pause = new AtomicBoolean();
    var checking = new CountDownLatch(1);
    var resume = new CountDownLatch(1);
    try (var owner =
            new DeepStreamScratch(
                root,
                QUOTA,
                QUOTA,
                () -> {
                  if (pause.get()) {
                    checking.countDown();
                    await(resume);
                  }
                  return 1L << 30;
                });
        var spilling = owner.createScope();
        var retiring = owner.createScope();
        var workers = Executors.newFixedThreadPool(2)) {
      var retiredRun = retiring.createRun(8);
      long bothScopes = owner.reservedBytes();
      pause.set(true);
      var pendingRun = workers.submit(() -> spilling.createRun(8));
      try {
        assertThat(checking.await(5, TimeUnit.SECONDS)).isTrue();

        workers.submit(retiring::close).get(2, TimeUnit.SECONDS);

        assertThat(Files.exists(retiredRun)).isFalse();
        assertThat(owner.reservedBytes()).isLessThan(bothScopes);
        assertThat(pendingRun.isDone()).isFalse();
      } finally {
        resume.countDown();
      }
      assertThat(Files.exists(pendingRun.get(5, TimeUnit.SECONDS))).isTrue();
    }
    try (var entries = Files.list(root)) {
      assertThat(entries.map(Path::getFileName).map(Path::toString).toList())
          .containsExactly("owner.lock");
    }
  }

  @Test
  public void createRun_diskSpaceSampleRacesWithCompletedWrite_preservesFreeSpaceFloor()
      throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    long floor = 64L << 20;
    var usable = new AtomicLong(floor + QUOTA);
    var pauseSample = new AtomicBoolean();
    var sampled = new CountDownLatch(1);
    var resume = new CountDownLatch(1);
    try (var owner =
            new DeepStreamScratch(
                root,
                QUOTA,
                QUOTA,
                () -> {
                  long free = usable.get();
                  if (pauseSample.getAndSet(false)) {
                    sampled.countDown();
                    await(resume);
                  }
                  return free;
                });
        var writing = owner.createScope();
        var competing = owner.createScope();
        var worker = Executors.newSingleThreadExecutor()) {
      var firstRun = writing.createRun(4096);
      long charged = owner.reservedBytes();
      usable.set(floor + 8192);
      pauseSample.set(true);
      var racingRun = worker.submit(() -> competing.createRun(8));
      try {
        assertThat(sampled.await(5, TimeUnit.SECONDS)).isTrue();
        Files.write(firstRun, new byte[4096]);
        usable.addAndGet(-4096);
        writing.wrote(firstRun, 4096);
        writing.written(firstRun);
      } finally {
        resume.countDown();
      }

      var failure =
          assertThrows(ExecutionException.class, () -> racingRun.get(5, TimeUnit.SECONDS));
      assertThat(failure).hasCauseThat().isInstanceOf(VectorStreamResourceLimitException.class);
      assertThat(owner.reservedBytes()).isEqualTo(charged);

      writing.retire(firstRun);
      usable.addAndGet(4096);
      assertThat(Files.exists(competing.createRun(8))).isTrue();
    }
  }

  private static void await(CountDownLatch resume) throws IOException {
    try {
      if (!resume.await(10, TimeUnit.SECONDS)) {
        throw new IOException("Timed out waiting to resume the free-space check");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    }
  }

  @Test
  public void open_lockedRoot_doesNotDeleteLiveRuns() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA);
        var scope = owner.createScope()) {
      Path run = scope.createRun(8);
      Files.write(run, new byte[] {1, 2, 3});

      assertThrows(IOException.class, () -> new DeepStreamScratch(root, QUOTA, QUOTA));
      assertThat(Files.readAllBytes(run)).isEqualTo(new byte[] {1, 2, 3});
    }
  }

  @Test
  public void open_uninitializedNonemptyRoot_preservesExistingFiles() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    Files.createDirectory(
        root,
        java.nio.file.attribute.PosixFilePermissions.asFileAttribute(
            java.nio.file.attribute.PosixFilePermissions.fromString("rwx------")));
    Path run = Files.createDirectory(root.resolve("cursor-123")).resolve("run-456.bin");
    Files.write(run, new byte[] {1, 2, 3});

    assertThrows(IOException.class, () -> new DeepStreamScratch(root, QUOTA, QUOTA));

    assertThat(Files.readAllBytes(run)).isEqualTo(new byte[] {1, 2, 3});
  }

  @Test
  public void open_unrecognizedOwnerFile_preservesContentsEvenInEmptyRoot() throws Exception {
    Path root = this.temp.getRoot().toPath();
    Files.setPosixFilePermissions(
        root, java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"));
    Path marker = Files.writeString(root.resolve("owner.lock"), "unrelated owner");

    assertThrows(
        IOException.class,
        () -> {
          try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA)) {
            assertThat(owner.reservedBytes()).isEqualTo(0);
          }
        });
    assertThat(Files.readString(marker)).isEqualTo("unrelated owner");
  }

  @Test
  public void open_partialOwnerSignature_finishesInitializationAndCanReopen() throws Exception {
    Path root = this.temp.getRoot().toPath();
    Files.setPosixFilePermissions(
        root, java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"));
    Path marker = Files.writeString(root.resolve("owner.lock"), "mongot-vec");

    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA);
        var scope = owner.createScope()) {
      scope.createRun(8);
    }
    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      assertThat(Files.readString(marker)).isEqualTo("mongot-vector-stream-1\n");
      assertThat(owner.reservedBytes()).isEqualTo(0);
    }
  }

  @Test
  public void open_killedWriter_removesPartialRunsBeforeAdmission() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    var writer =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                Writer.class.getName(),
                root.toString())
            .redirectErrorStream(true)
            .start();
    try {
      try (var status = writer.inputReader()) {
        assertThat(status.readLine()).isEqualTo("ready");
        assertThrows(IOException.class, () -> new DeepStreamScratch(root, QUOTA, QUOTA));
        writer.destroyForcibly();
        assertThat(writer.waitFor(5, TimeUnit.SECONDS)).isTrue();
      }

      try (var recovered = new DeepStreamScratch(root, QUOTA, QUOTA)) {
        try (var files = Files.list(root)) {
          assertThat(files.map(p -> p.getFileName().toString()).toList())
              .containsExactly("owner.lock");
        }
        assertThat(recovered.reservedBytes()).isEqualTo(0L);
      }
    } finally {
      writer.destroyForcibly();
    }
  }

  @Test
  public void close_failedDelete_keepsChargeUntilRetry() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      var scope = owner.createScope();
      Path run = scope.createRun(8);
      Files.delete(run);
      Files.createDirectory(run);
      Path blocker = Files.createFile(run.resolve("blocker"));
      long charge = owner.reservedBytes();
      Path removable = scope.createRun(8);

      scope.close();
      assertThat(owner.reservedBytes()).isEqualTo(charge);
      assertThat(Files.exists(removable)).isFalse();
      Files.delete(blocker);
      owner.retryCleanup();

      assertThat(owner.reservedBytes()).isEqualTo(0);
    }
  }

  @Test
  public void open_linkInAbandonedScope_preservesTargetAndRecoversAfterLinkRemoval()
      throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      assertThat(owner.reservedBytes()).isEqualTo(0);
    }
    Path unrelated = Files.writeString(this.temp.newFile().toPath(), "keep");
    Path abandoned = Files.createDirectory(root.resolve("cursor-7"));
    Path link = Files.createSymbolicLink(abandoned.resolve("run-1.bin"), unrelated);

    assertThrows(IOException.class, () -> new DeepStreamScratch(root, QUOTA, QUOTA));
    assertThat(Files.readString(unrelated)).isEqualTo("keep");
    assertThat(Files.isSymbolicLink(link)).isTrue();

    Files.delete(link);
    try (var recovered = new DeepStreamScratch(root, QUOTA, QUOTA);
        var replacement = recovered.createScope()) {
      assertThat(Files.exists(abandoned)).isFalse();
      assertThat(Files.isRegularFile(replacement.createRun(8))).isTrue();
    }
  }

  @Test
  public void open_blockedRunWithinAbandonedCursor_stillReclaimsSiblingRuns() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      assertThat(owner.reservedBytes()).isEqualTo(0);
    }
    Path abandoned = Files.createDirectory(root.resolve("cursor-1"));
    // Alternate names so the outcome is independent of which name sorts first.
    for (int i = 0; i < 2; i++) {
      Path blocked = Files.createDirectory(abandoned.resolve("run-" + i + ".bin"));
      Path marker = Files.writeString(blocked.resolve("diagnostic.txt"), "preserve");
      Path valid = Files.write(abandoned.resolve("run-" + (1 - i) + ".bin"), new byte[4096]);

      assertThrows(IOException.class, () -> new DeepStreamScratch(root, QUOTA, QUOTA));
      assertThrows(IOException.class, () -> new DeepStreamScratch(root, QUOTA, QUOTA));

      assertThat(Files.readString(marker)).isEqualTo("preserve");
      assertThat(Files.exists(valid)).isFalse();
      Files.delete(marker);
      Files.delete(blocked);
    }
    try (var recovered = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      assertThat(Files.exists(abandoned)).isFalse();
      assertThat(recovered.reservedBytes()).isEqualTo(0);
    }
  }

  @Test
  public void open_oneUnreclaimableCursor_stillCleansIndependentAbandonedCursors()
      throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      assertThat(owner.reservedBytes()).isEqualTo(0);
    }
    // Alternate which cursor contains the unexpected file. Directory order is unspecified.
    for (int blocked = 0; blocked < 2; blocked++) {
      Path bad = Files.createDirectory(root.resolve("cursor-" + blocked));
      Path marker = Files.writeString(bad.resolve("diagnostic.txt"), "preserve");
      Path good = Files.createDirectory(root.resolve("cursor-" + (1 - blocked)));
      Path run = Files.write(good.resolve("run-23.bin"), new byte[4096]);

      assertThrows(IOException.class, () -> new DeepStreamScratch(root, QUOTA, QUOTA));
      // The background reaper reopens the same root after a failed startup sweep.
      assertThrows(IOException.class, () -> new DeepStreamScratch(root, QUOTA, QUOTA));
      assertThat(Files.readString(marker)).isEqualTo("preserve");
      assertThat(Files.exists(run)).isFalse();
      assertThat(Files.exists(good)).isFalse();
      Files.delete(marker);
      Files.delete(bad);
    }
  }

  @Test
  public void open_partiallyReclaimedScratch_finishesSweepAcrossAbandonedCursors()
      throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      assertThat(owner.reservedBytes()).isEqualTo(0);
    }
    // State visible after a writer dies and recovery itself stops between unlinks.
    Files.createDirectory(root.resolve("cursor-1"));
    Path partial = Files.createDirectory(root.resolve("cursor-2"));
    Files.write(partial.resolve("run-7.bin"), new byte[] {1, 2, 3});
    Path unopened = Files.createDirectory(root.resolve("cursor-3"));
    Files.createFile(unopened.resolve("run-8.bin"));
    Files.createFile(unopened.resolve("run-9.bin"));

    try (var recovered = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      try (var files = Files.list(root)) {
        assertThat(files.map(path -> path.getFileName().toString()).toList())
            .containsExactly("owner.lock");
      }
      try (var fresh = recovered.createScope()) {
        assertThat(Files.exists(fresh.createRun(4096))).isTrue();
      }
      assertThat(recovered.reservedBytes()).isEqualTo(0);
    }
  }

  @Test
  public void recoverConfiguredRoot_tighterQuotaReclaimsAbandonedRuns() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      assertThat(owner.reservedBytes()).isEqualTo(0);
    }
    Path oldRun = Files.createDirectory(root.resolve("cursor-1")).resolve("run-1.bin");
    Files.write(oldRun, new byte[4096]);

    runRecoveryProcess(root, "quota");

    assertThat(Files.exists(oldRun)).isFalse();
  }

  @Test
  public void configured_recoveryFailure_defersResweepUntilRecovery() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var owner = new DeepStreamScratch(root, QUOTA, QUOTA)) {
      assertThat(owner.reservedBytes()).isEqualTo(0);
    }
    Files.writeString(root.resolve("unexpected"), "preserve");

    runRecoveryProcess(root, "blocked");

    try (var files = Files.list(root)) {
      assertThat(files.map(p -> p.getFileName().toString()).toList()).containsExactly("owner.lock");
    }
  }

  @Test
  public void configured_concurrentFirstCallers_shareSuccessfulRecovery() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");

    runRecoveryProcess(root, "concurrent");

    try (var files = Files.list(root)) {
      assertThat(files.map(p -> p.getFileName().toString()).toList()).containsExactly("owner.lock");
    }
  }

  private static void runRecoveryProcess(Path root, String mode) throws Exception {
    var process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                "-Dmongot.vectorStream.scratchPath=" + root,
                "-Dmongot.vectorStream.scratchBytes=" + QUOTA,
                "-Dmongot.vectorStream.cursorScratchBytes=" + ("blocked".equals(mode) ? QUOTA : ""),
                Recovery.class.getName(),
                root.toString(),
                mode)
            .redirectErrorStream(true)
            .start();
    try {
      assertThat(process.waitFor(5, TimeUnit.SECONDS)).isTrue();
      com.google.common.truth.Truth.assertWithMessage(
              new String(
                  process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8))
          .that(process.exitValue())
          .isEqualTo(0);
    } finally {
      process.destroyForcibly();
    }
  }

  public static final class Recovery {
    public static void main(String[] args) throws Exception {
      Path root = Path.of(args[0]);
      if ("concurrent".equals(args[1])) {
        assertConcurrentInitialization();
        return;
      }
      DeepStreamScratch.recoverConfiguredRoot();
      if ("blocked".equals(args[1])) {
        Path sibling = Files.createDirectory(root.resolve("cursor-2")).resolve("run-2.bin");
        Files.createFile(sibling);
        assertThrows(IOException.class, DeepStreamScratch::configured);
        assertThrows(IOException.class, DeepStreamScratch::configured);
        assertThat(Files.exists(sibling)).isTrue();
        Files.delete(root.resolve("unexpected"));
        DeepStreamScratch.recoverConfiguredRoot();
      }
      try (var scope = DeepStreamScratch.configured().createScope()) {
        assertThat(Files.exists(scope.createRun(4096))).isTrue();
      }
    }

    private static void assertConcurrentInitialization() throws Exception {
      var opening = new CountDownLatch(1);
      var secondEntered = new CountDownLatch(1);
      var resume = new CountDownLatch(1);
      var original = System.getProperties();
      System.setProperties(
          new Properties(original) {
            @Override
            public String getProperty(String key) {
              if (key.equals("mongot.vectorStream.scratchBytes")) {
                opening.countDown();
                try {
                  await(resume);
                } catch (IOException e) {
                  throw new java.io.UncheckedIOException(e);
                }
              } else if (key.equals("mongot.vectorStream.scratchPath") && opening.getCount() == 0) {
                secondEntered.countDown();
              }
              return super.getProperty(key);
            }
          });

      try (var workers = Executors.newFixedThreadPool(2)) {
        var first = workers.submit(DeepStreamScratch::configured);
        try {
          assertThat(opening.await(2, TimeUnit.SECONDS)).isTrue();
          var second = workers.submit(DeepStreamScratch::configured);
          assertThat(secondEntered.await(2, TimeUnit.SECONDS)).isTrue();
          assertThrows(TimeoutException.class, () -> second.get(100, TimeUnit.MILLISECONDS));
          resume.countDown();
          var owner = first.get(2, TimeUnit.SECONDS);
          assertThat(second.get(2, TimeUnit.SECONDS)).isSameInstanceAs(owner);
          try (var scope = owner.createScope()) {
            assertThat(Files.exists(scope.createRun(4096))).isTrue();
          }
        } finally {
          resume.countDown();
        }
      } finally {
        System.setProperties(original);
      }
    }
  }

  public static final class Writer {
    public static void main(String[] args) throws Exception {
      var owner = new DeepStreamScratch(Path.of(args[0]), QUOTA, QUOTA);
      var scope = owner.createScope();
      var run = scope.createRun(4096);
      Files.write(run, new byte[] {1, 2, 3});
      System.out.println("ready");
      System.in.read();
    }
  }
}
