package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class DeepStreamScratchTest {
  private static final long QUOTA = 1L << 24;
  @Rule public final TemporaryFolder temp = new TemporaryFolder();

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
