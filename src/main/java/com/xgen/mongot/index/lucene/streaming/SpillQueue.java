package com.xgen.mongot.index.lucene.streaming;

import com.google.errorprone.annotations.Var;
import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractQueue;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.PriorityQueue;
import java.util.zip.CRC32C;
import org.jetbrains.annotations.Nullable;

/** Single-owner priority queue with sorted runs and binary merging of runs. */
final class SpillQueue<E> extends AbstractQueue<E> {
  private static final int RECORD_BYTES = 8;
  private static final int READ_ENTRIES = 256;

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
  private final ArrayList<@Nullable Run> levels = new ArrayList<>();
  private final Comparator<E> order;
  private final Codec<E> codec;
  private final ScratchSupplier scratch;
  private final WorkCheck workCheck;
  private final int capacity;
  private int spilled;
  private long spillRecords;
  private boolean pilot = true;

  SpillQueue(
      Comparator<E> order,
      Codec<E> codec,
      ScratchSupplier scratch,
      WorkCheck workCheck,
      int capacity) {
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
    if (this.resident.size() > this.capacity) {
      spill();
    }
  }

  @Override
  public boolean offer(E value) {
    this.resident.add(value);
    if (!this.pilot && this.resident.size() > this.capacity) {
      spill();
    }
    return true;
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
    if (residentWins()) {
      return this.resident.remove();
    }
    if (this.heads.isEmpty()) {
      return null;
    }
    try {
      Run run = this.heads.remove();
      E entry = run.head;
      run.consume();
      if (run.remaining > 0) {
        this.heads.add(run);
      } else {
        this.levels.set(run.level, null);
        this.scratch.get().retire(run.path);
      }
      this.spilled--;
      return entry;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void spill() {
    var entries = new ArrayList<>(this.resident);
    entries.sort(this.order);
    this.resident.clear();
    int keep = this.capacity / 2;
    this.resident.addAll(entries.subList(0, keep));
    try {
      var scope = this.scratch.get();
      int count = entries.size() - keep;
      Path path = scope.createRun(runBytes(count));
      try (var out = new RunWriter(path)) {
        for (int i = keep; i < entries.size(); i++) {
          out.write(entries.get(i));
        }
        out.flush();
      }
      scope.written(path);
      @Var Run next = new Run(path, count, 0);
      this.spilled += count;
      this.spillRecords += count;
      while (next.level < this.levels.size()) {
        Run old = this.levels.get(next.level);
        if (old == null) {
          break;
        }
        this.heads.remove(old);
        next = merge(scope, old, next);
        this.levels.set(old.level, null);
      }
      if (next.level == this.levels.size()) {
        this.levels.add(next);
      } else {
        this.levels.set(next.level, next);
      }
      this.heads.add(next);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private Run merge(DeepStreamScratch.Scope scope, Run left, Run right) throws IOException {
    int count = Math.addExact(left.remaining, right.remaining);
    Path path = scope.createRun(runBytes(count));
    try (var out = new RunWriter(path)) {
      while (left.remaining > 0 || right.remaining > 0) {
        Run run =
            right.remaining == 0
                    || (left.remaining > 0 && this.order.compare(left.head, right.head) <= 0)
                ? left
                : right;
        out.write(run.head);
        run.consume();
      }
      out.flush();
    }
    scope.written(path);
    Run run = new Run(path, count, left.level + 1);
    this.spillRecords += count;
    scope.retire(left.path);
    scope.retire(right.path);
    return run;
  }

  private static long runBytes(int count) {
    return (long) count * RECORD_BYTES + (long) Math.ceilDiv(count, READ_ENTRIES) * Integer.BYTES;
  }

  private final class RunWriter implements Closeable {
    private final ByteBuffer block =
        ByteBuffer.allocate(READ_ENTRIES * RECORD_BYTES + Integer.BYTES);
    private final OutputStream output;

    RunWriter(Path path) throws IOException {
      this.output = Files.newOutputStream(path);
    }

    void write(E entry) throws IOException {
      this.block.putInt(codec.id(entry)).putInt(Float.floatToRawIntBits(codec.score(entry)));
      if (this.block.remaining() == Integer.BYTES) {
        flush();
      }
    }

    void flush() throws IOException {
      if (this.block.position() == 0) {
        return;
      }
      workCheck.check();
      var checksum = new CRC32C();
      checksum.update(this.block.array(), 0, this.block.position());
      this.block.putInt((int) checksum.getValue());
      this.output.write(this.block.array(), 0, this.block.position());
      this.block.clear();
    }

    @Override
    public void close() throws IOException {
      this.output.close();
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
    final Path path;
    final int level;
    final ByteBuffer buffer = ByteBuffer.allocate(READ_ENTRIES * RECORD_BYTES + Integer.BYTES);
    long offset;
    int remaining;
    E head;

    Run(Path path, int entries, int level) throws IOException {
      this.path = path;
      this.remaining = entries;
      this.level = level;
      this.buffer.limit(0);
      this.head = read();
    }

    void consume() throws IOException {
      if (--this.remaining > 0) {
        this.head = read();
      }
    }

    E read() throws IOException {
      if (!this.buffer.hasRemaining()) {
        workCheck.check();
        this.buffer.clear();
        int payload = Math.min(this.remaining, READ_ENTRIES) * RECORD_BYTES;
        this.buffer.limit(payload + Integer.BYTES);
        try (var in = FileChannel.open(this.path)) {
          if (this.offset == 0 && in.size() != runBytes(this.remaining)) {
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
        var checksum = new CRC32C();
        checksum.update(this.buffer.array(), 0, payload);
        if (this.buffer.getInt(payload) != (int) checksum.getValue()) {
          throw new IOException("Invalid vector stream spill block checksum");
        }
        this.buffer.limit(payload);
        this.buffer.position(0);
      }
      return codec.decode(this.buffer.getInt(), Float.intBitsToFloat(this.buffer.getInt()));
    }
  }
}
