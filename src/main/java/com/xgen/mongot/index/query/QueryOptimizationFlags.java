package com.xgen.mongot.index.query;

import com.xgen.mongot.index.synonym.SynonymRegistry;
import java.util.Optional;
import java.util.function.BooleanSupplier;

public record QueryOptimizationFlags(
    boolean omitSearchDocumentResults,
    Optional<BooleanSupplier> partitionDrillSidewaysGate,
    Optional<SynonymRegistry.Lookup> synonyms) {
  public QueryOptimizationFlags(boolean omitResults, Optional<BooleanSupplier> gate) {
    this(omitResults, gate, Optional.empty());
  }

  public QueryOptimizationFlags forFacetOpening() {
    return this.synonyms.isPresent()
        ? this
        : new QueryOptimizationFlags(
            this.omitSearchDocumentResults,
            this.partitionDrillSidewaysGate,
            Optional.of(new SynonymRegistry.Lookup()));
  }

  public QueryOptimizationFlags(boolean omitSearchDocumentResults) {
    this(omitSearchDocumentResults, Optional.empty());
  }

  public static final QueryOptimizationFlags DEFAULT_OPTIONS = new QueryOptimizationFlags(false);
}
