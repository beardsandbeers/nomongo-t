package com.xgen.mongot.index.lucene.streaming;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.errorprone.annotations.Var;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Random;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class SpillQueueTest {
  private record Entry(int doc, float score) {}

  private static final Comparator<Entry> ORDER =
      Comparator.comparingDouble(Entry::score).reversed().thenComparingInt(Entry::doc);
  private static final SpillQueue.Codec<Entry> CODEC =
      new SpillQueue.Codec<>() {
        @Override
        public int id(Entry entry) {
          return entry.doc();
        }

        @Override
        public float score(Entry entry) {
          return entry.score();
        }

        @Override
        public Entry decode(int id, float score) {
          return new Entry(id, score);
        }
      };

  @Rule public final TemporaryFolder temp = new TemporaryFolder();

  @Test
  public void poll_interleavedRunsAndTiedScores_matchesInMemoryQueue() throws Exception {
    try (var storage =
            new DeepStreamScratch(
                this.temp.getRoot().toPath().resolve("scratch"), 1L << 24, 1L << 24);
        var scope = storage.createScope()) {
      var queue = new SpillQueue<>(ORDER, CODEC, () -> scope, () -> {}, 8);
      queue.finishPilot();

      compareToReference(queue);

      assertThat(queue.poll()).isNull();
      assertThat(storage.reservedBytes()).isEqualTo(4096L);
    }
  }

  private static void compareToReference(SpillQueue<Entry> queue) {
    var reference = new PriorityQueue<>(ORDER);
    var random = new Random(583);
    for (int id = 0; id < 3000; id++) {
      var entry = new Entry(id, random.nextInt(32));
      queue.add(entry);
      reference.add(entry);
      if (id % 3 == 0) {
        assertThat(queue.peek()).isEqualTo(reference.peek());
        assertThat(queue.remove()).isEqualTo(reference.remove());
      }
    }
    while (!reference.isEmpty()) {
      assertThat(queue.remove()).isEqualTo(reference.remove());
    }
  }

  @Test
  public void poll_duringLargeMerge_resumesAfterSeveralConsumedBlocks() throws Exception {
    try (var storage =
            new DeepStreamScratch(
                this.temp.getRoot().toPath().resolve("scratch"), 1L << 24, 1L << 24);
        var scope = storage.createScope()) {
      var queue = new SpillQueue<>(ORDER, CODEC, () -> scope, () -> {}, 512);
      var expected = new PriorityQueue<>(ORDER);
      for (int id = 0; id < 8_448; id++) {
        var entry = new Entry(id, id % 41);
        queue.offer(entry);
        expected.offer(entry);
      }
      queue.finishPilot(); // One 8192-record cold run, 256 resident.
      for (int id = 8_448; id < 8_705; id++) {
        var entry = new Entry(id, id % 41);
        queue.offer(entry);
        expected.offer(entry);
      }
      // The second spill starts an 8449-record merge. Pops drain multiple blocks of its
      // inputs before publication; only the 256 resident records can come from elsewhere.
      while (!expected.isEmpty()) {
        assertThat(queue.peek()).isEqualTo(expected.peek());
        assertThat(queue.remove()).isEqualTo(expected.remove());
      }
      assertThat(storage.reservedBytes()).isEqualTo(4096);
    }
  }

  @Test
  public void offer_spillEnabledPilot_chargesMemoryBeforeAcceptingFirstEntry() throws Exception {
    try (var memory = new DeepStreamMemory()) {
      var queue =
          new SpillQueue<>(
              ORDER,
              CODEC,
              () -> {
                throw new AssertionError("A single entry fits in RAM");
              },
              () -> {},
              16,
              memory);
      try (var other = new DeepStreamMemory()) {
        other.reserve(DeepStreamMemory.LIMIT);
        var failure = assertThrows(UncheckedIOException.class, () -> queue.add(new Entry(1, 1)));
        assertThat(failure.getCause())
            .isInstanceOf(com.xgen.mongot.index.query.VectorStreamResourceLimitException.class);
        assertThat(queue.size()).isEqualTo(0);
        assertThat(memory.bytes()).isEqualTo(0);
      }

      queue.add(new Entry(2, 2));
      queue.finishPilot();
      assertThat(queue.remove()).isEqualTo(new Entry(2, 2));
      assertThat(memory.bytes()).isGreaterThan(0);
    }
  }

  @Test
  public void offer_memoryOnlyGrowth_reservesBeforeMutationAndReusesHighWaterMark()
      throws Exception {
    try (var memory = new DeepStreamMemory();
        var other = new DeepStreamMemory()) {
      var queue =
          new SpillQueue<>(
              ORDER,
              CODEC,
              () -> {
                throw new AssertionError("Unexpected spill");
              },
              () -> {},
              SpillQueue.MEMORY_ONLY,
              memory);
      queue.finishPilot();
      for (int id = 0; id < 3; id++) {
        queue.offer(new Entry(id, id));
      }
      long firstGrowth = memory.bytes();
      assertThat(firstGrowth).isGreaterThan(0L);
      other.reserve(DeepStreamMemory.LIMIT - firstGrowth);
      queue.remove();
      queue.offer(new Entry(3, 3));
      assertThat(memory.bytes()).isEqualTo(firstGrowth);

      var accepted =
          new java.util.ArrayList<>(List.of(new Entry(0, 0), new Entry(1, 1), new Entry(3, 3)));
      var error =
          assertThrows(
              UncheckedIOException.class,
              () -> {
                for (int id = 4; id < 8192; id++) {
                  var entry = new Entry(id, id);
                  queue.offer(entry);
                  accepted.add(entry);
                }
              });
      assertThat(error.getCause())
          .isInstanceOf(com.xgen.mongot.index.query.VectorStreamResourceLimitException.class);
      assertThat(queue.peek()).isEqualTo(accepted.getLast());
      assertThat(queue.size()).isEqualTo(accepted.size());
      assertThat(memory.bytes()).isEqualTo(firstGrowth);
    }
  }

  @Test
  public void offer_deepBacklog_boundsForegroundWrites() throws Exception {
    int hotEntries = 512;
    // A generous per-operation ceiling in records. Grow the backlog to 64 hot queues.
    // Count physical record encodings independently of the queue's own spill counters.
    var writes = new java.util.concurrent.atomic.AtomicLong();
    var countingCodec =
        new SpillQueue.Codec<Entry>() {
          @Override
          public int id(Entry entry) {
            writes.incrementAndGet();
            return CODEC.id(entry);
          }

          @Override
          public float score(Entry entry) {
            return CODEC.score(entry);
          }

          @Override
          public Entry decode(int id, float score) {
            return CODEC.decode(id, score);
          }
        };
    try (var storage =
            new DeepStreamScratch(
                this.temp.getRoot().toPath().resolve("scratch"), 1L << 24, 1L << 24);
        var scope = storage.createScope()) {
      var queue = new SpillQueue<>(ORDER, countingCodec, () -> scope, () -> {}, hotEntries);
      queue.finishPilot();
      @Var long peak = 0;
      for (int i = 0; i < 64 * hotEntries; i++) {
        long before = writes.get();
        queue.offer(new Entry(i, i));
        peak = Math.max(peak, writes.get() - before);
      }

      assertThat(writes.get()).isGreaterThan(0L);
      assertThat(peak).isAtMost(8L * hotEntries);
    }
  }

  @Test
  public void offer_interruptedDuringMerge_releasesInputsAndPartialOutput() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var storage = new DeepStreamScratch(root, 1L << 24, 1L << 24)) {
      try (var scope = storage.createScope()) {
        var queue =
            new SpillQueue<>(
                ORDER,
                CODEC,
                () -> scope,
                () -> {
                  // Two complete input runs and an output being written.
                  try (var paths = Files.walk(root)) {
                    if (paths.filter(path -> path.toString().endsWith(".bin")).count() == 3) {
                      throw new java.io.InterruptedIOException("cancel compaction");
                    }
                  }
                },
                2);
        queue.finishPilot();
        for (int i = 0; i < 4; i++) {
          queue.add(new Entry(i, i));
        }

        var error = assertThrows(UncheckedIOException.class, () -> queue.add(new Entry(4, 4)));
        assertThat(error.getCause()).isInstanceOf(java.io.InterruptedIOException.class);
      }
      assertThat(storage.reservedBytes()).isEqualTo(0);
      try (var files = Files.list(root)) {
        assertThat(files.map(path -> path.getFileName().toString()).toList())
            .containsExactly("owner.lock");
      }
    }
  }

  @Test
  public void offer_quotaFailure_reclaimsPartialCursorOnClose() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var storage = new DeepStreamScratch(root, 4096, 4096)) {
      try (var scope = storage.createScope()) {
        var queue = new SpillQueue<>(ORDER, CODEC, () -> scope, () -> {}, 2);
        queue.finishPilot();
        queue.add(new Entry(1, 1));
        queue.add(new Entry(2, 2));

        var failure = assertThrows(UncheckedIOException.class, () -> queue.add(new Entry(3, 3)));

        assertThat(failure.getCause()).hasMessageThat().contains("quota");
      }

      assertThat(storage.reservedBytes()).isEqualTo(0L);
    }
  }

  @Test
  public void offer_sharedQuotaFailsDuringMerge_otherCursorDrainsAndReusesCharge()
      throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var storage = new DeepStreamScratch(root, 32_768, 32_768)) {
      try (var first = storage.createScope()) {
        var survivor = new SpillQueue<>(ORDER, CODEC, () -> first, () -> {}, 2);
        survivor.finishPilot();
        var prefix = List.of(new Entry(1, 1), new Entry(2, 2), new Entry(3, 3));
        survivor.addAll(prefix);
        long survivorCharge = storage.reservedBytes();
        try (var second = storage.createScope()) {
          var competing = new SpillQueue<>(ORDER, CODEC, () -> second, () -> {}, 2);
          competing.finishPilot();
          competing.addAll(prefix);
          competing.add(new Entry(4, 4));

          // The two input runs fit, but their merge output needs another charged block.
          var failure =
              assertThrows(UncheckedIOException.class, () -> competing.add(new Entry(5, 5)));
          assertThat(failure.getCause()).hasMessageThat().contains("storage quota");
          assertThat(storage.reservedBytes()).isEqualTo(32_768);
        }

        assertThat(storage.reservedBytes()).isEqualTo(survivorCharge);
        survivor.add(new Entry(4, 4));
        survivor.add(new Entry(5, 5));
        assertThat(
                java.util.stream.Stream.generate(survivor::remove)
                    .limit(5)
                    .map(Entry::doc)
                    .toList())
            .containsExactly(5, 4, 3, 2, 1)
            .inOrder();
        assertThat(storage.reservedBytes()).isEqualTo(4096);
      }
      assertThat(storage.reservedBytes()).isEqualTo(0);
    }
  }

  @Test
  public void poll_corruptColdBlock_failsAndRetiresScratch() throws Exception {
    Path root = this.temp.getRoot().toPath().resolve("scratch");
    try (var storage = new DeepStreamScratch(root, 1L << 24, 1L << 24)) {
      try (var scope = storage.createScope()) {
        var queue = new SpillQueue<>(ORDER, CODEC, () -> scope, () -> {}, 512);
        queue.finishPilot();
        addDescending(queue);
        Path run = onlyRun(root);
        // The first block is cached. Corrupt the next block before it is read.
        try (var channel = java.nio.channels.FileChannel.open(run, StandardOpenOption.WRITE)) {
          channel.write(java.nio.ByteBuffer.wrap(new byte[] {(byte) 0xff}), 2052);
        }

        var failure =
            assertThrows(
                UncheckedIOException.class,
                () -> {
                  while (queue.poll() != null) {}
                });

        assertThat(failure.getCause()).hasMessageThat().contains("checksum");
      }

      assertThat(storage.reservedBytes()).isEqualTo(0L);
    }
  }

  private static void addDescending(SpillQueue<Entry> queue) {
    for (int id = 0; id < 513; id++) {
      queue.add(new Entry(id, 513 - id));
    }
  }

  private static Path onlyRun(Path root) throws IOException {
    try (var files = Files.walk(root)) {
      return files
          .filter(path -> path.getFileName().toString().endsWith(".bin"))
          .findFirst()
          .orElseThrow();
    }
  }
}
