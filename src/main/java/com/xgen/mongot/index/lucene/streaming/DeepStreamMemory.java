package com.xgen.mongot.index.lucene.streaming;

import com.xgen.mongot.index.query.VectorStreamResourceLimitException;

/** Tracks one reader cursor's high-water reservations against the process-wide traversal budget. */
final class DeepStreamMemory implements AutoCloseable {
  static final long LIMIT = 256L << 20;
  // All changes to the process total and individual cursor charges use the same short lock.
  private static long total;
  private long reserved;

  void reserve(long bytes) throws VectorStreamResourceLimitException {
    synchronized (DeepStreamMemory.class) {
      if (bytes > LIMIT - total) {
        throw new VectorStreamResourceLimitException("Deep vector stream memory quota exceeded");
      }
      total += bytes;
      this.reserved += bytes;
    }
  }

  long bytes() {
    synchronized (DeepStreamMemory.class) {
      return this.reserved;
    }
  }

  @Override
  public void close() {
    synchronized (DeepStreamMemory.class) {
      total -= this.reserved;
      this.reserved = 0;
    }
  }
}
