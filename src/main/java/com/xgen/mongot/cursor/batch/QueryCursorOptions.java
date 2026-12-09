package com.xgen.mongot.cursor.batch;

import java.util.Objects;
import java.util.Optional;

/** These are server-supplied options provided when a cursor is first established. */
public class QueryCursorOptions extends BatchCursorOptions {

  private static final QueryCursorOptions DEFAULT_OPTIONS =
      new QueryCursorOptions(Optional.empty(), Optional.empty(), false);
  private final boolean requireSequenceTokens;
  private final boolean binaryShardSortKeys;

  public QueryCursorOptions(
      Optional<Integer> docsRequested, Optional<Integer> batchSize, boolean requireSequenceTokens) {
    this(docsRequested, batchSize, requireSequenceTokens, false);
  }

  private QueryCursorOptions(
      Optional<Integer> docsRequested,
      Optional<Integer> batchSize,
      boolean requireSequenceTokens,
      boolean binaryShardSortKeys) {
    super(docsRequested, batchSize);
    this.binaryShardSortKeys = binaryShardSortKeys;
    this.requireSequenceTokens = requireSequenceTokens;
  }

  /** Default cursor option values if none are provided by the server. */
  public static QueryCursorOptions empty() {
    return DEFAULT_OPTIONS;
  }

  /**
   * True if a downstream stage relies on 'searchSequenceTokens` being provided in {@link
   * com.xgen.mongot.index.SearchResult}.
   */
  public boolean requireSequenceTokens() {
    return this.requireSequenceTokens;
  }

  /** The planner chose v2 for this cursor. GetMore retains the opening representation. */
  @SuppressWarnings("removal")
  public QueryCursorOptions withBinaryShardSortKeys() {
    return new QueryCursorOptions(
        this.docsRequested, this.batchSize, this.requireSequenceTokens, true);
  }

  public boolean binaryShardSortKeys() {
    return this.binaryShardSortKeys;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    QueryCursorOptions that = (QueryCursorOptions) o;
    return this.requireSequenceTokens == that.requireSequenceTokens
        && this.binaryShardSortKeys == that.binaryShardSortKeys
        && super.equals(that);
  }

  @Override
  public int hashCode() {
    return Objects.hash(this.requireSequenceTokens, this.binaryShardSortKeys, super.hashCode());
  }
}
