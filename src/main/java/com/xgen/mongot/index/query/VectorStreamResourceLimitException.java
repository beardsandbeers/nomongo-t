package com.xgen.mongot.index.query;

import java.io.IOException;

/** A deep vector stream could not reserve its bounded working storage. */
public final class VectorStreamResourceLimitException extends IOException {
  public VectorStreamResourceLimitException(String message) {
    super(message);
  }
}
