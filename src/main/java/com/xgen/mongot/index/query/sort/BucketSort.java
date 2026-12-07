package com.xgen.mongot.index.query.sort;

import java.util.function.Consumer;
import org.apache.lucene.search.SortField;

/** Creates a collector-private sort field. Queues keep their own slots across leaf changes. */
public interface BucketSort {
  SortField forBuckets(Consumer<Runnable> onLeafChange);
}
