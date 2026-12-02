package com.xgen.mongot.index.lucene.streaming;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.AbstractQueue;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.PriorityQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32C;
import org.jetbrains.annotations.Nullable;

/** Single-owner priority queue with sorted runs and binary merging of runs. */
final class SpillQueue<E> extends AbstractQueue<E> {
  static final int MEMORY_ONLY = Integer.MAX_VALUE;
  private static final int RECORD_BYTES = 8;
  private static final int READ_ENTRIES = 256;
  private static final int BLOCK_BYTES = READ_ENTRIES * RECORD_BYTES + Integer.BYTES;
  // Runs are never resumed across processes. Identity stays with the cursor, outside the file.
  private static final AtomicLong NEXT_RUN_ID = new AtomicLong();

  // Advance every busy level faster than new records arrive, without finishing a large run in one
  // queue operation. With int-sized queues the number of binary levels is bounded as well.
  private static final int MERGE_SLICE = 8;

  interface Codec<E> {
    int id(E entry);

    float score(E entry);

    E decode(int id, float score);
  }

  interface ScratchSupplier {
    DeepStreamScratch.Scope get() throws IOException;
  }

  interface WorkCheck {
    void check() throws IOException;
  }

  private final PriorityQueue<E> resident;
  private final PriorityQueue<Run> heads;
  private final ArrayList<Level> levels = new ArrayList<>();
  private int busyLevels;
  private final Comparator<E> order;
  private final Codec<E> codec;
  private final ScratchSupplier scratch;
  private final WorkCheck workCheck;
  private final int capacity;
  private final @Nullable DeepStreamMemory memory;
  private int paidCapacity;
  private int spilled;
  private long spillRecords;
  private boolean pilot = true;

  SpillQueue(
      Comparator<E> order,
      Codec<E> codec,
      ScratchSupplier scratch,
      WorkCheck workCheck,
      int capacity) {
    this(order, codec, scratch, workCheck, capacity, null);
  }

  SpillQueue(
      Comparator<E> order,
      Codec<E> codec,
      ScratchSupplier scratch,
      WorkCheck workCheck,
      int capacity,
      @Nullable DeepStreamMemory memory) {
    this.memory = memory;
    this.order = order;
    this.codec = codec;
    this.scratch = scratch;
    this.workCheck = workCheck;
    this.capacity = capacity;
    this.resident = new PriorityQueue<>(order);
    this.heads = new PriorityQueue<>((a, b) -> order.compare(a.head, b.head));
  }

  void finishPilot() {
    this.pilot = false;
    try {
      if (this.resident.size() > this.capacity) {
        spill();
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void reserveGrowth(int size) throws IOException {
    if (this.memory != null && size > this.paidCapacity) {
      int additional = Math.max(64, size - this.paidCapacity);
      this.memory.reserve(80L * additional);
      this.paidCapacity = Math.addExact(this.paidCapacity, additional);
    }
  }

  @Override
  public boolean offer(E value) {
    try {
      reserveGrowth(this.resident.size() + 1);
      this.resident.add(value);
      if (!this.pilot && this.resident.size() > this.capacity) {
        spill();
      }
      advanceMerges();
      return true;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private boolean residentWins() {
    return !this.resident.isEmpty()
        && (this.heads.isEmpty()
            || this.order.compare(this.resident.element(), this.heads.element().head) <= 0);
  }

  @Override
  public @Nullable E peek() {
    if (residentWins()) {
      return this.resident.peek();
    }
    return this.heads.isEmpty() ? null : this.heads.element().head;
  }

  @Override
  public @Nullable E poll() {
    try {
      if (residentWins()) {
        E entry = this.resident.remove();
        advanceMerges();
        return entry;
      }
      if (this.heads.isEmpty()) {
        return null;
      }
      Run run = this.heads.remove();
      E entry = run.head;
      run.consume();
      if (run.remaining > 0) {
        this.heads.add(run);
      } else if (!run.merging) {
        // A compactor keeps its inputs until it publishes or both inputs drain.
        this.levels.get(run.level).waiting.remove(run);
        this.scratch.get().retire(run.path);
      }
      advanceMerges();
      this.spilled--;
      return entry;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void spill() throws IOException {
    var entries = new ArrayList<>(this.resident);
    entries.sort(this.order);
    this.resident.clear();
    int keep = this.capacity / 2;
    this.resident.addAll(entries.subList(0, keep));
    var scope = this.scratch.get();
    int count = entries.size() - keep;
    Path path = scope.createRun(runBytes(count));
    var writer = new RunWriter(scope, path);
    for (int i = keep; i < entries.size(); i++) {
      writer.write(entries.get(i));
    }
    writer.flush();
    scope.written(path);
    this.spilled += count;
    this.spillRecords += count;
    addRun(new Run(writer, count, 0, 0));
  }

  private final class Level {
    final ArrayDeque<Run> waiting = new ArrayDeque<>();
    @Nullable Merge merge;
  }

  private void addRun(Run run) throws IOException {
    if (run.level == this.levels.size()) {
      this.levels.add(new Level());
    }
    var level = this.levels.get(run.level);
    this.heads.add(run);
    level.waiting.addLast(run);
    startMerge(level);
  }

  private void startMerge(Level level) throws IOException {
    if (level.merge == null && level.waiting.size() >= 2) {
      level.merge = new Merge(level.waiting.removeFirst(), level.waiting.removeFirst());
      this.busyLevels++;
    }
  }

  private void advanceMerges() throws IOException {
    if (this.busyLevels == 0) {
      return;
    }
    for (int i = 0; i < this.levels.size(); i++) {
      var level = this.levels.get(i);
      if (level.merge != null && level.merge.advance()) {
        level.merge = null;
        this.busyLevels--;
        startMerge(level);
      }
    }
  }

  /** The original heads serve pops while independent readers merge their sorted suffixes. */
  private final class Merge {
    final Run left;
    final Run right;
    final Run leftCopy;
    final Run rightCopy;
    final int count;
    final Path path;
    final RunWriter output;
    final DeepStreamScratch.Scope scope;

    Merge(Run left, Run right) throws IOException {
      this.left = left;
      this.right = right;
      this.scope = SpillQueue.this.scratch.get();
      this.count = Math.addExact(left.remaining, right.remaining);
      this.path = this.scope.createRun(runBytes(this.count));
      this.output = new RunWriter(this.scope, this.path);
      this.leftCopy = new Run(left);
      this.rightCopy = new Run(right);
      left.merging = true;
      right.merging = true;
    }

    boolean advance() throws IOException {
      if (this.left.remaining == 0 && this.right.remaining == 0) {
        retireInputs();
        this.scope.retire(this.path);
        return true;
      }
      for (int i = 0; i < MERGE_SLICE; i++) {
        Run run =
            this.rightCopy.remaining == 0
                    || (this.leftCopy.remaining > 0
                        && SpillQueue.this.order.compare(this.leftCopy.head, this.rightCopy.head)
                            <= 0)
                ? this.leftCopy
                : this.rightCopy;
        this.output.write(run.head);
        SpillQueue.this.spillRecords++;
        run.consume();
        if (this.leftCopy.remaining == 0 && this.rightCopy.remaining == 0) {
          this.output.flush();
          this.scope.written(this.path);
          // Pops from either input always consume a prefix of their sorted union. Seek straight
          // to the first unconsumed entry, including when that prefix spans many checksum blocks.
          int consumed = this.count - (this.left.remaining + this.right.remaining);
          var merged = new Run(this.output, this.count, this.left.level + 1, consumed);
          SpillQueue.this.heads.remove(this.left);
          SpillQueue.this.heads.remove(this.right);
          retireInputs();
          addRun(merged);
          return true;
        }
      }
      return false;
    }

    void retireInputs() {
      this.scope.retire(this.left.path);
      this.scope.retire(this.right.path);
    }
  }

  private static long runBytes(int count) {
    return (long) count * RECORD_BYTES + (long) Math.ceilDiv(count, READ_ENTRIES) * Integer.BYTES;
  }

  private static int blockChecksum(long runId, int block, byte[] payload, int length) {
    var checksum = new CRC32C();
    checksum.update(
        ByteBuffer.allocate(Long.BYTES + Integer.BYTES).putLong(runId).putInt(block).array());
    checksum.update(payload, 0, length);
    return (int) checksum.getValue();
  }

  private final class RunWriter {
    private final long runId = NEXT_RUN_ID.getAndIncrement();
    private int blockNumber;
    private final ByteBuffer block = ByteBuffer.allocate(BLOCK_BYTES);
    private final Path path;
    private final DeepStreamScratch.Scope scope;

    RunWriter(DeepStreamScratch.Scope scope, Path path) {
      this.scope = scope;
      this.path = path;
    }

    void write(E entry) throws IOException {
      this.block
          .putInt(SpillQueue.this.codec.id(entry))
          .putInt(Float.floatToRawIntBits(SpillQueue.this.codec.score(entry)));
      if (this.block.remaining() == Integer.BYTES) {
        flush();
      }
    }

    void flush() throws IOException {
      if (this.block.position() == 0) {
        return;
      }
      SpillQueue.this.workCheck.check();
      this.block.putInt(
          blockChecksum(this.runId, this.blockNumber++, this.block.array(), this.block.position()));
      try (var out = Files.newOutputStream(this.path, StandardOpenOption.APPEND)) {
        out.write(this.block.array(), 0, this.block.position());
      }
      this.scope.wrote(this.path, this.block.position());
      this.block.clear();
    }
  }

  long spillRecords() {
    return this.spillRecords;
  }

  @Override
  public int size() {
    return Math.addExact(this.resident.size(), this.spilled);
  }

  @Override
  public Iterator<E> iterator() {
    if (this.spilled > 0) {
      throw new UnsupportedOperationException("Spilled priority queue only supports ordered pops");
    }
    return this.resident.iterator();
  }

  private final class Run {
    final long runId;
    final Path path;
    final int level;
    final ByteBuffer buffer = ByteBuffer.allocate(BLOCK_BYTES);
    long offset;
    int remaining;
    E head;

    final int entries;
    boolean merging;

    Run(RunWriter writer, int entries, int level, int consumed) throws IOException {
      this.runId = writer.runId;
      this.path = writer.path;
      this.entries = entries;
      this.level = level;
      int block = consumed / READ_ENTRIES;
      this.offset = (long) block * BLOCK_BYTES;
      this.remaining = entries - block * READ_ENTRIES;
      this.buffer.limit(0);
      this.head = read();
      int skip = consumed % READ_ENTRIES;
      if (skip > 0) {
        this.buffer.position(skip * RECORD_BYTES);
        this.head = read();
        this.remaining -= skip;
      }
    }

    Run(Run source) {
      this.runId = source.runId;
      this.path = source.path;
      this.entries = source.entries;
      this.level = source.level;
      this.offset = source.offset;
      this.remaining = source.remaining;
      this.head = source.head;
      this.buffer.put(source.buffer.duplicate()).flip();
    }

    void consume() throws IOException {
      if (--this.remaining > 0) {
        this.head = read();
      }
    }

    E read() throws IOException {
      if (!this.buffer.hasRemaining()) {
        SpillQueue.this.workCheck.check();
        this.buffer.clear();
        int block = (int) (this.offset / BLOCK_BYTES);
        int payload = Math.min(this.remaining, READ_ENTRIES) * RECORD_BYTES;
        this.buffer.limit(payload + Integer.BYTES);
        try (var in = FileChannel.open(this.path)) {
          if (in.size() != runBytes(this.entries)) {
            throw new IOException("Invalid vector stream spill run size");
          }
          while (this.buffer.hasRemaining()) {
            int read = in.read(this.buffer, this.offset);
            if (read <= 0) {
              throw new IOException("Truncated vector stream spill run");
            }
            this.offset += read;
          }
        }
        if (this.buffer.getInt(payload)
            != blockChecksum(this.runId, block, this.buffer.array(), payload)) {
          throw new IOException("Invalid vector stream spill block checksum");
        }
        this.buffer.limit(payload);
        this.buffer.position(0);
      }
      return SpillQueue.this.codec.decode(
          this.buffer.getInt(), Float.intBitsToFloat(this.buffer.getInt()));
    }
  }
}
