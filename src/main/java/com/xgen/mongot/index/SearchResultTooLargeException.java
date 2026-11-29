package com.xgen.mongot.index;

/** A single search hit exceeds the byte budget for an empty batch. */
public final class SearchResultTooLargeException extends IllegalStateException {
  public SearchResultTooLargeException() {
    super("Search result output exceeds BSON size limit");
  }
}
