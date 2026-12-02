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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.lucene.util.IOSupplier;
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

  private static volatile boolean initialRecoveryComplete;
  private static volatile @Nullable DeepStreamScratch shared;
  private final Path root;
  private final FileChannel channel;
  private final FileLock lock;
  private final long limit;
  private final long cursorLimit;
  private final IOSupplier<Long> usableSpace;
  // The root monitor protects accounting and the scope registry. Filesystem operations use
  // only the owning scope's lock so a slow volume operation cannot block another cursor here.
  private final Map<Path, Scope> scopes = new HashMap<>();
  private long bytes;
  private long pendingWriteBytes;
  private long reportedWriteBytes;
  private int slots;
  private boolean closed;

  static boolean hasConfiguredRoot() {
    return System.getProperty(ROOT_PROPERTY) != null;
  }

  /** Runs crash recovery for a configured root before opening a spill-enabled cursor. */
  public static void recoverConfiguredRoot() {
    if (hasConfiguredRoot() && !initializeRecovery()) {
      recoverAndReap();
    }
  }

  private static void recoverAndReap() {
    try {
      var owner = recover();
      if (owner != null) {
        owner.retryCleanup();
      }
    } catch (IOException | RuntimeException e) {
      LOG.log(System.Logger.Level.ERROR, "Vector stream scratch is unavailable", e);
    }
  }

  private static synchronized @Nullable DeepStreamScratch recover() throws IOException {
    String path = System.getProperty(ROOT_PROPERTY);
    if (path == null) {
      return null;
    }
    if (shared == null) {
      long limit = Long.getLong("mongot.vectorStream.scratchBytes", 8L << 30);
      long cursorLimit =
          Long.getLong("mongot.vectorStream.cursorScratchBytes", Math.min(2L << 30, limit));
      shared = new DeepStreamScratch(Path.of(path), limit, cursorLimit);
    }
    return shared;
  }

  static @Nullable DeepStreamScratch configured() throws IOException {
    if (!hasConfiguredRoot()) {
      return null;
    }
    // Library users may open a cursor without going through the service startup path.
    if (!initialRecoveryComplete) {
      initializeRecovery();
    }
    var available = shared;
    if (available == null) {
      throw new VectorStreamResourceLimitException("Vector stream scratch recovery is unavailable");
    }
    return available;
  }

  private static synchronized boolean initializeRecovery() {
    if (initialRecoveryComplete) {
      return false;
    }
    // First callers share the outcome. Afterward only explicit recovery and the reaper retry.
    recoverAndReap();
    var reaper =
        Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("vector-stream-scratch-reaper").factory());
    reaper.scheduleWithFixedDelay(DeepStreamScratch::recoverAndReap, 10, 10, TimeUnit.SECONDS);
    initialRecoveryComplete = true;
    return true;
  }

  DeepStreamScratch(Path root, long limit, long cursorLimit) throws IOException {
    this(root, limit, cursorLimit, null);
  }

  DeepStreamScratch(Path root, long limit, long cursorLimit, @Nullable IOSupplier<Long> usableSpace)
      throws IOException {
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
    this.usableSpace =
        usableSpace != null ? usableSpace : () -> Files.getFileStore(this.root).getUsableSpace();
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
      if (cursorLimit < BLOCK || cursorLimit > limit) {
        throw new IllegalArgumentException("Invalid vector stream scratch quotas");
      }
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
    @Var IOException failure = null;
    try (var runs = Files.newDirectoryStream(directory)) {
      for (Path run : runs) {
        try {
          if (!run.getFileName().toString().matches("run-[0-9]+\\.bin")
              || !Files.isRegularFile(run, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Unexpected file in vector stream scratch: " + run);
          }
          Files.delete(run);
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
    Files.delete(directory);
  }

  Scope createScope() throws IOException {
    return createScope(null);
  }

  Scope createScope(@Nullable DeepStreamMemory memory) throws IOException {
    reserve(BLOCK);
    try {
      var path = Files.createTempDirectory(this.root, "cursor-");
      var scope = new Scope(path, memory);
      synchronized (this) {
        this.scopes.put(path, scope);
        reportWrite(BLOCK);
      }
      return scope;
    } catch (IOException | RuntimeException e) {
      release(BLOCK, BLOCK);
      throw e;
    }
  }

  private void reserve(long charge) throws IOException {
    long before;
    synchronized (this) {
      checkQuota(charge);
      before = this.reportedWriteBytes;
    }
    long available = this.usableSpace.get() - FREE_RESERVE;
    synchronized (this) {
      checkQuota(charge);
      // Include writes reported during the sample. They may have left pendingWriteBytes after
      // the filesystem measured free space. Writes already reflected in the sample are safe
      // to count conservatively here.
      long duringSample = this.reportedWriteBytes - before;
      if (available - this.pendingWriteBytes - duringSample < charge) {
        throw new VectorStreamResourceLimitException(
            "Vector stream scratch storage quota exceeded");
      }
      this.bytes += charge;
      this.pendingWriteBytes += charge;
      this.slots++;
    }
  }

  private void checkQuota(long charge) throws IOException {
    if (this.closed) {
      throw new IOException("Vector stream scratch owner is closed");
    }
    if (charge > this.limit - this.bytes || this.slots == MAX_FILES) {
      throw new VectorStreamResourceLimitException("Vector stream scratch storage quota exceeded");
    }
  }

  private synchronized void reportWrite(long written) {
    this.reportedWriteBytes += written;
    this.pendingWriteBytes -= written;
  }

  private synchronized void releasePending(long pending) {
    this.pendingWriteBytes -= pending;
  }

  private synchronized void release(long charge, long pending) {
    this.bytes -= charge;
    this.pendingWriteBytes -= pending;
    this.slots--;
  }

  synchronized long reservedBytes() {
    return this.bytes;
  }

  void retryCleanup() {
    List<Scope> snapshot;
    synchronized (this) {
      snapshot = List.copyOf(this.scopes.values());
    }
    snapshot.forEach(Scope::tryCleanup);
  }

  @Override
  public void close() throws IOException {
    synchronized (this) {
      if (this.closed) {
        return;
      }
      // A reservation also covers directory creation before it is in the scope registry.
      if (this.slots != 0) {
        throw new IOException("Vector stream scratch still has cursor directories");
      }
      this.closed = true;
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
    private final ReentrantLock scopeLock = new ReentrantLock();
    private long bytes = BLOCK;
    private long peakBytes = BLOCK;
    private boolean closed;
    private boolean removed;

    Scope(Path directory, @Nullable DeepStreamMemory memory) {
      this.memory = memory;
      this.directory = directory;
    }

    Path createRun(long payloadBytes) throws IOException {
      this.scopeLock.lock();
      try {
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
          reportWrite(BLOCK);
          this.bytes += charge;
          this.peakBytes = Math.max(this.peakBytes, this.bytes);
          return run;
        } catch (IOException | RuntimeException e) {
          release(charge, charge);
          throw e;
        }
      } finally {
        this.scopeLock.unlock();
      }
    }

    void wrote(Path file, long bytes) {
      this.scopeLock.lock();
      try {
        var charge = this.files.get(file);
        long before = Math.ceilDiv(charge.written, BLOCK);
        charge.written += bytes;
        long allocated = (Math.ceilDiv(charge.written, BLOCK) - before) * BLOCK;
        if (allocated != 0) {
          charge.pending -= allocated;
          reportWrite(allocated);
        }
      } finally {
        this.scopeLock.unlock();
      }
    }

    void written(Path file) {
      this.scopeLock.lock();
      try {
        var charge = this.files.get(file);
        releasePending(charge.pending);
        charge.pending = 0;
      } finally {
        this.scopeLock.unlock();
      }
    }

    long peakBytes() {
      return this.peakBytes;
    }

    void retire(Path file) {
      this.scopeLock.lock();
      try {
        var charge = this.files.get(file);
        charge.retired = true;
        try {
          delete(file, charge);
          this.files.remove(file);
        } catch (IOException e) {
          LOG.log(System.Logger.Level.WARNING, "Unable to remove vector stream run", e);
        }
      } finally {
        this.scopeLock.unlock();
      }
    }

    private void delete(Path file, RunCharge charge) throws IOException {
      Files.deleteIfExists(file);
      this.bytes -= charge.bytes;
      release(charge.bytes, charge.pending);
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
      if (this.closed && !this.removed) {
        Files.deleteIfExists(this.directory);
        this.removed = true;
        synchronized (DeepStreamScratch.this) {
          DeepStreamScratch.this.scopes.remove(this.directory);
          release(BLOCK, 0);
        }
      }
    }

    private void tryCleanup() {
      if (!this.scopeLock.tryLock()) {
        return;
      }
      try {
        deleteRetired();
      } catch (IOException e) {
        LOG.log(System.Logger.Level.WARNING, "Unable to remove vector stream scratch", e);
      } finally {
        this.scopeLock.unlock();
      }
    }

    @Override
    public void close() {
      this.scopeLock.lock();
      try {
        if (!this.closed) {
          this.closed = true;
          try {
            deleteRetired();
          } catch (IOException e) {
            LOG.log(
                System.Logger.Level.WARNING, "Unable to remove vector stream cursor scratch", e);
          }
        }
      } finally {
        this.scopeLock.unlock();
      }
    }
  }

  private static final class RunCharge {
    final long bytes;
    long pending;
    long written;
    boolean retired;

    RunCharge(long bytes) {
      this.bytes = bytes;
      this.pending = bytes - BLOCK;
    }
  }
}
