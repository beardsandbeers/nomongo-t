package com.xgen.mongot.index.query;

/** The stream needs another discovery after spending its explicit node budget. */
public final class VectorStreamDiscoveryLimitException extends IllegalArgumentException {
  public VectorStreamDiscoveryLimitException(int limit) {
    super("Streaming vector search exceeded maxCachedNodes=" + limit);
  }
}
