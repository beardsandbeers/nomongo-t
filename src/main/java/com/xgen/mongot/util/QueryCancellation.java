package com.xgen.mongot.util;

import java.util.concurrent.CancellationException;

/** Transport-independent cancellation for counting and reduction work outside Lucene search. */
public final class QueryCancellation {
  private static final Runnable NOOP = QueryCancellation::noOp;
  private static final ThreadLocal<Runnable> CURRENT = ThreadLocal.withInitial(() -> NOOP);

  private QueryCancellation() {}

  private static void noOp() {}

  /** Capture at construction when work may later run on a partition/counting worker. */
  public static Runnable capture() {
    return CURRENT.get();
  }

  public static void check() {
    CURRENT.get().run();
  }

  /** Add a lifetime check without discarding the caller's transport or cursor cancellation. */
  public static Scope withAdditionalCheck(Runnable check) {
    var previous = CURRENT.get();
    return openScope(
        previous == NOOP || previous == check
            ? check
            : () -> {
              previous.run();
              check.run();
            });
  }

  public static Scope openScope(Runnable check) {
    var previous = CURRENT.get();
    CURRENT.set(check);
    return new Scope(previous);
  }

  /** A query owner closed while work was still running, possibly on a partition worker. */
  public static final class OwnerClosedException extends CancellationException {
    public OwnerClosedException() {
      super("Index cursors are closing");
    }
  }

  public static final class Scope implements AutoCloseable {
    private final Runnable previous;

    private Scope(Runnable previous) {
      this.previous = previous;
    }

    @Override
    public void close() {
      if (this.previous == NOOP) {
        CURRENT.remove();
      } else {
        CURRENT.set(this.previous);
      }
    }
  }
}
