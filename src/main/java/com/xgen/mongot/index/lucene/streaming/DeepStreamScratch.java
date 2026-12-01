package com.xgen.mongot.index.lucene.streaming;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.query.VectorStreamResourceLimitException;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.util.IOUtils;
import org.jetbrains.annotations.Nullable;

/** Owns one private scratch root for the lifetime of the process. */
public final class DeepStreamScratch implements Closeable {
  private static final System.Logger LOG = System.getLogger(DeepStreamScratch.class.getName());
  private static final String ROOT_PROPERTY = "mongot.vectorStream.scratchPath";
  private static final String LOCK = "owner.lock";
  private static final byte[] SIGNATURE =
      "mongot-vector-stream-1\n".getBytes(StandardCharsets.US_ASCII);
  private static final int MAX_FILES = 4096;
  private static final int MAX_CURSOR_FILES = 512;
  private static final long BLOCK = 4096;
  private static final long FREE_RESERVE = 64L << 20;
  private static final Set<Path> OWNED_ROOTS = new HashSet<>();

  private static @Nullable DeepStreamScratch shared;
  private static boolean reaperStarted;
  private final Path root;
  private final FileChannel channel;
  private final FileLock lock;
  private final long limit;
  private final long cursorLimit;
  private final Map<Path, Scope> scopes = new HashMap<>();
  private long bytes;
  private long pendingWriteBytes;
  private int slots;

  static boolean hasConfiguredRoot() {
    return System.getProperty(ROOT_PROPERTY) != null;
  }

  /** Runs crash recovery for a configured root before opening a spill-enabled cursor. */
  public static synchronized void recoverConfiguredRoot() {
    if (!hasConfiguredRoot()) {
      return;
    }
    startReaper();
    recoverAndReap();
  }

  private static void recoverAndReap() {
    try {
      var scratch = configured();
      if (scratch != null) {
        scratch.retryCleanup();
      }
    } catch (IOException | RuntimeException e) {
      LOG.log(System.Logger.Level.ERROR, "Vector stream scratch is unavailable", e);
    }
  }

  static synchronized @Nullable DeepStreamScratch configured() throws IOException {
    String path = System.getProperty(ROOT_PROPERTY);
    if (path == null) {
      return null;
    }
    if (shared == null) {
      shared =
          new DeepStreamScratch(
              Path.of(path),
              Long.getLong("mongot.vectorStream.scratchBytes", 8L << 30),
              Long.getLong("mongot.vectorStream.cursorScratchBytes", 2L << 30));
      startReaper();
    }
    return shared;
  }

  private static synchronized void startReaper() {
    if (!reaperStarted) {
      var reaper =
          Executors.newSingleThreadScheduledExecutor(
              Thread.ofPlatform().daemon().name("vector-stream-scratch-reaper").factory());
      reaper.scheduleWithFixedDelay(DeepStreamScratch::recoverAndReap, 10, 10, TimeUnit.SECONDS);
      reaperStarted = true;
    }
  }

  DeepStreamScratch(Path root, long limit, long cursorLimit) throws IOException {
    if (cursorLimit < BLOCK || cursorLimit > limit) {
      throw new IllegalArgumentException("Invalid vector stream scratch quotas");
    }
    this.limit = limit;
    this.cursorLimit = cursorLimit;
    Files.createDirectories(
        root, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
    if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)
        || !Files.getPosixFilePermissions(root)
            .equals(PosixFilePermissions.fromString("rwx------"))) {
      throw new IOException("Vector stream scratch root must be a private directory: " + root);
    }
    this.root = root.toRealPath();
    synchronized (OWNED_ROOTS) {
      if (!OWNED_ROOTS.add(this.root)) {
        throw new IOException("Vector stream scratch root is already in use: " + this.root);
      }
    }
    try {
      this.channel =
          FileChannel.open(
              this.root.resolve(LOCK),
              StandardOpenOption.CREATE,
              StandardOpenOption.READ,
              StandardOpenOption.WRITE,
              LinkOption.NOFOLLOW_LINKS);
    } catch (IOException | RuntimeException | Error e) {
      forgetRoot();
      throw e;
    }
    try {
      var acquired = this.channel.tryLock();
      if (acquired == null) {
        throw new IOException("Vector stream scratch root is already in use: " + root);
      }
      this.lock = acquired;
      verifyRootSignature();
      recoverAbandonedCursors();
    } catch (IOException | RuntimeException | Error e) {
      IOUtils.closeWhileHandlingException(this.channel);
      forgetRoot();
      throw e;
    }
  }

  private void recoverAbandonedCursors() throws IOException {
    var fileStore = Files.getFileStore(this.root);
    @Var IOException firstFailure = null;
    try (var entries = Files.newDirectoryStream(this.root)) {
      for (Path entry : entries) {
        var name = entry.getFileName().toString();
        if (name.equals(LOCK)) {
          continue;
        }
        try {
          if (!name.matches("cursor-[0-9]+")
              || !Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)
              || !Files.getFileStore(entry).equals(fileStore)) {
            throw new IOException("Unexpected entry in vector stream scratch root: " + entry);
          }
          reclaim(entry);
        } catch (IOException e) {
          if (firstFailure == null) {
            firstFailure = e;
          }
        }
      }
    }
    // Keep spill admission closed until every abandoned directory can be reclaimed.
    if (firstFailure != null) {
      throw firstFailure;
    }
  }

  private void verifyRootSignature() throws IOException {
    long length = this.channel.size();
    if (length > SIGNATURE.length) {
      throw new IOException("Unrecognized vector stream scratch owner: " + this.root);
    }
    var found = ByteBuffer.allocate((int) length);
    this.channel.position(0);
    while (found.hasRemaining()) {
      if (this.channel.read(found) <= 0) {
        throw new IOException("Could not read vector stream scratch owner: " + this.root);
      }
    }
    if (!Arrays.equals(found.array(), 0, found.capacity(), SIGNATURE, 0, found.capacity())) {
      throw new IOException("Unrecognized vector stream scratch owner: " + this.root);
    }
    if (length == SIGNATURE.length) {
      return;
    }
    // The signature must be durable before the first cursor directory can be created.
    // Recover an interrupted initialization only if the directory still has no other files.
    try (var entries =
        Files.newDirectoryStream(this.root, path -> !path.getFileName().toString().equals(LOCK))) {
      if (entries.iterator().hasNext()) {
        throw new IOException("Unrecognized vector stream scratch root: " + this.root);
      }
    }
    var signature = ByteBuffer.wrap(SIGNATURE, (int) length, SIGNATURE.length - (int) length);
    while (signature.hasRemaining()) {
      this.channel.write(signature);
    }
    this.channel.force(true);
  }

  private void forgetRoot() {
    synchronized (OWNED_ROOTS) {
      OWNED_ROOTS.remove(this.root);
    }
  }

  private static void reclaim(Path directory) throws IOException {
    try (var runs = Files.newDirectoryStream(directory)) {
      for (Path run : runs) {
        if (!run.getFileName().toString().matches("run-[0-9]+\\.bin")
            || !Files.isRegularFile(run, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("Unexpected file in vector stream scratch: " + run);
        }
        Files.delete(run);
      }
    }
    Files.delete(directory);
  }

  Scope createScope() throws IOException {
    return createScope(null);
  }

  synchronized Scope createScope(@Nullable DeepStreamMemory memory) throws IOException {
    reserve(BLOCK);
    try {
      var path = Files.createTempDirectory(this.root, "cursor-");
      var scope = new Scope(path, memory);
      this.scopes.put(path, scope);
      return scope;
    } catch (IOException | RuntimeException e) {
      release(BLOCK);
      throw e;
    }
  }

  private void reserve(long charge) throws IOException {
    if (charge > this.limit - this.bytes
        || this.slots == MAX_FILES
        || Files.getFileStore(this.root).getUsableSpace() - FREE_RESERVE - this.pendingWriteBytes
            < charge) {
      throw new VectorStreamResourceLimitException("Vector stream scratch storage quota exceeded");
    }
    this.bytes += charge;
    this.slots++;
  }

  private void release(long charge) {
    this.bytes -= charge;
    this.slots--;
  }

  synchronized long reservedBytes() {
    return this.bytes;
  }

  synchronized void retryCleanup() {
    this.scopes
        .values()
        .removeIf(
            scope -> {
              try {
                scope.deleteRetired();
              } catch (IOException e) {
                LOG.log(System.Logger.Level.WARNING, "Unable to remove vector stream scratch", e);
              }
              return scope.removed;
            });
  }

  @Override
  public synchronized void close() throws IOException {
    if (!this.scopes.isEmpty()) {
      throw new IOException("Vector stream scratch still has cursor directories");
    }
    try {
      IOUtils.close(this.lock::close, this.channel);
    } finally {
      forgetRoot();
    }
  }

  final class Scope implements Closeable {
    private final Path directory;
    private final @Nullable DeepStreamMemory memory;
    private int reservedRunSlots;
    private final Map<Path, RunCharge> files = new HashMap<>();
    private long bytes = BLOCK;
    private long peakBytes = BLOCK;
    private boolean closed;
    private boolean removed;

    Scope(Path directory, @Nullable DeepStreamMemory memory) {
      this.memory = memory;
      this.directory = directory;
    }

    Path createRun(long payloadBytes) throws IOException {
      synchronized (DeepStreamScratch.this) {
        long charge = Math.ceilDiv(payloadBytes, BLOCK) * BLOCK + BLOCK;
        if (this.closed) {
          throw new IOException("Vector stream scratch cursor is closed");
        }
        if (charge > DeepStreamScratch.this.cursorLimit - this.bytes
            || this.files.size() == MAX_CURSOR_FILES) {
          throw new VectorStreamResourceLimitException(
              "Vector stream cursor scratch quota exceeded");
        }
        if (this.memory != null && this.files.size() == this.reservedRunSlots) {
          // A run can retain its block, a compaction reader snapshot, and writer staging.
          this.memory.reserve(8192);
          this.reservedRunSlots++;
        }
        reserve(charge);
        try {
          Path run = Files.createTempFile(this.directory, "run-", ".bin");
          this.files.put(run, new RunCharge(charge));
          DeepStreamScratch.this.pendingWriteBytes += charge;
          this.bytes += charge;
          this.peakBytes = Math.max(this.peakBytes, this.bytes);
          return run;
        } catch (IOException | RuntimeException e) {
          release(charge);
          throw e;
        }
      }
    }

    void written(Path file) {
      synchronized (DeepStreamScratch.this) {
        var charge = this.files.get(file);
        DeepStreamScratch.this.pendingWriteBytes -= charge.bytes;
        charge.writing = false;
      }
    }

    long peakBytes() {
      return this.peakBytes;
    }

    void retire(Path file) {
      synchronized (DeepStreamScratch.this) {
        var charge = this.files.get(file);
        charge.retired = true;
        try {
          delete(file, charge);
          this.files.remove(file);
        } catch (IOException e) {
          LOG.log(System.Logger.Level.WARNING, "Unable to remove vector stream run", e);
        }
      }
    }

    private void delete(Path file, RunCharge charge) throws IOException {
      Files.deleteIfExists(file);
      if (charge.writing) {
        DeepStreamScratch.this.pendingWriteBytes -= charge.bytes;
      }
      this.bytes -= charge.bytes;
      release(charge.bytes);
    }

    private void deleteRetired() throws IOException {
      @Var IOException failure = null;
      var entries = this.files.entrySet().iterator();
      while (entries.hasNext()) {
        var entry = entries.next();
        if (this.closed || entry.getValue().retired) {
          try {
            delete(entry.getKey(), entry.getValue());
            entries.remove();
          } catch (IOException e) {
            if (failure == null) {
              failure = e;
            } else {
              failure.addSuppressed(e);
            }
          }
        }
      }
      if (failure != null) {
        throw failure;
      }
      if (this.closed) {
        Files.deleteIfExists(this.directory);
        release(BLOCK);
        this.removed = true;
      }
    }

    @Override
    public void close() {
      synchronized (DeepStreamScratch.this) {
        if (!this.closed) {
          this.closed = true;
          try {
            deleteRetired();
            DeepStreamScratch.this.scopes.remove(this.directory);
          } catch (IOException e) {
            LOG.log(
                System.Logger.Level.WARNING, "Unable to remove vector stream cursor scratch", e);
          }
        }
      }
    }
  }

  private static final class RunCharge {
    final long bytes;
    boolean writing = true;
    boolean retired;

    RunCharge(long bytes) {
      this.bytes = bytes;
    }
  }
}
