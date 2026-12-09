package com.xgen.mongot.index.lucene.query.custom;

import static com.google.common.truth.Truth.assertThat;

import org.junit.Test;

public class ComputedDisjunctionTest {
  @Test
  public void rankBufferFitsExactlyTheOccupanciesEligibleForSorting() {
    for (int width = 1; width <= 1024; width++) {
      int capacity = ComputedDisjunction.positionedRankCapacity(width);
      assertThat(capacity).isAtMost(width / 2);
      assertThat(sortWork(capacity)).isAtMost((long) width);
      if (capacity < width / 2) {
        assertThat(sortWork(capacity + 1)).isGreaterThan((long) width);
      }
    }
    assertThat(ComputedDisjunction.positionedRankCapacity(Integer.MAX_VALUE))
        .isEqualTo(Integer.MAX_VALUE / 28);
  }

  private static long sortWork(int positioned) {
    for (int levels = 0; ; levels++) {
      if ((1L << levels) >= positioned) {
        return (long) positioned * (1 + levels);
      }
    }
  }
}
