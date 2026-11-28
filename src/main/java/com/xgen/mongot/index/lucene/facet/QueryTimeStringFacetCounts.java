package com.xgen.mongot.index.lucene.facet;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.apache.lucene.facet.FacetResult;
import org.apache.lucene.facet.Facets;
import org.apache.lucene.facet.FacetsCollector;
import org.apache.lucene.facet.FacetsCollector.MatchingDocs;
import org.apache.lucene.facet.FacetsConfig;
import org.apache.lucene.facet.LabelAndValue;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.internal.hppc.IntCursor;
import org.apache.lucene.internal.hppc.IntIntHashMap;
import org.apache.lucene.search.ConjunctionUtils;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;

/**
 * Query-time string facet counting for token fields, used when the matching doc set is sparse
 * relative to the index.
 *
 * <p>Unlike {@link SortedSetDocValuesFacetCounts}, this class does not use a {@link
 * org.apache.lucene.facet.sortedset.SortedSetDocValuesReaderState} and never builds a global {@link
 * org.apache.lucene.index.OrdinalMap}. For each matching segment it counts per-segment ordinals of
 * the matching documents, resolves those ordinals with {@code lookupOrd}, and merges counts by term
 * string. The same value at different per-segment ordinals therefore combines without a global map.
 * Equal counts are ordered by Lucene ordinal (unsigned UTF-8 bytes), matching {@link
 * SortedSetDocValuesFacetCounts}.
 *
 * <p>Token fields use one Lucene field per facet, and the sorted-set terms are the facet values. A
 * segment with no sorted-set values for the field contributes nothing.
 */
public final class QueryTimeStringFacetCounts extends Facets {
  private final Runnable cancellationCheck = QueryCancellation.capture();

  private final String dim;
  private final String readField;
  private final boolean includeLegacy;
  private final Map<BytesRef, Long> termCounts = new HashMap<>();

  private QueryTimeStringFacetCounts(
      String dim, String readField, boolean includeLegacy, FacetsCollector hits)
      throws IOException {
    this.dim = dim;
    this.readField = readField;
    this.includeLegacy = includeLegacy;
    count(hits);
  }

  /**
   * Query-time counter for a token facet field.
   *
   * @param luceneField dedicated Lucene field whose sorted-set terms are the facet values
   */
  public static QueryTimeStringFacetCounts forTokenField(String luceneField, FacetsCollector hits)
      throws IOException {
    return new QueryTimeStringFacetCounts(luceneField, luceneField, false, hits);
  }

  /** Counts legacy labels and token values together, once per matching document and label. */
  public static QueryTimeStringFacetCounts forBsonAliases(
      String path, String tokenColumn, FacetsCollector hits) throws IOException {
    return new QueryTimeStringFacetCounts(path, tokenColumn, true, hits);
  }

  private void count(FacetsCollector hits) throws IOException {
    for (MatchingDocs matchingDocs : hits.getMatchingDocs()) {
      this.cancellationCheck.run();
      countOneSegment(matchingDocs);
    }
  }

  private void countOneSegment(MatchingDocs matchingDocs) throws IOException {
    if (matchingDocs.totalHits() == 0) {
      return;
    }
    LeafReader reader = matchingDocs.context().reader();
    SortedSetDocValues multiValues = DocValues.getSortedSet(reader, this.readField);
    if (multiValues == null) {
      return;
    }

    if (this.includeLegacy) {
      countAliasLabels(matchingDocs, multiValues, reader);
      return;
    }

    // Counting in segment-ordinal space is cheaper against SortedDocValues when the field is
    // single-valued (LUCENE-5309).
    SortedDocValues singleValues = DocValues.unwrapSingleton(multiValues);
    DocIdSetIterator valuesIt = singleValues != null ? singleValues : multiValues;
    DocIdSetIterator it =
        ConjunctionUtils.intersectIterators(
            Arrays.asList(matchingDocs.bits().iterator(), valuesIt));

    IntIntHashMap segCounts = new IntIntHashMap();
    if (singleValues != null) {
      for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
        this.cancellationCheck.run();
        segCounts.addTo(singleValues.ordValue(), 1);
      }
    } else {
      for (int doc = it.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = it.nextDoc()) {
        this.cancellationCheck.run();
        for (int i = 0; i < multiValues.docValueCount(); i++) {
          this.cancellationCheck.run();
          segCounts.addTo((int) multiValues.nextOrd(), 1);
        }
      }
    }

    for (IntCursor cursor : segCounts.keys()) {
      this.cancellationCheck.run();

      int segOrd = cursor.value;
      int count = segCounts.get(segOrd);
      if (count == 0) {
        continue;
      }
      // lookupOrd reuses its BytesRef. Copy before using it as a map key.
      BytesRef term = BytesRef.deepCopyOf(multiValues.lookupOrd(segOrd));
      this.termCounts.merge(term, (long) count, Long::sum);
    }
  }

  private void countAliasLabels(
      MatchingDocs matchingDocs, SortedSetDocValues tokens, LeafReader reader) throws IOException {
    var legacy = DocValues.getSortedSet(reader, FacetsConfig.DEFAULT_INDEX_FIELD_NAME);
    var matches = matchingDocs.bits().iterator();
    var labels = new HashSet<BytesRef>();
    var legacyLabels = new HashMap<Long, BytesRef>();
    var tokenLabels = new HashMap<Long, BytesRef>();
    for (int doc = matches.nextDoc();
        doc != DocIdSetIterator.NO_MORE_DOCS;
        doc = matches.nextDoc()) {
      this.cancellationCheck.run();
      labels.clear();
      if (legacy.advanceExact(doc)) {
        for (int i = 0; i < legacy.docValueCount(); i++) {
          this.cancellationCheck.run();
          long ord = legacy.nextOrd();
          if (!legacyLabels.containsKey(ord)) {
            var path = FacetsConfig.stringToPath(legacy.lookupOrd(ord).utf8ToString());
            legacyLabels.put(
                ord, path.length == 2 && path[0].equals(this.dim) ? new BytesRef(path[1]) : null);
          }
          var label = legacyLabels.get(ord);
          if (label != null) {
            labels.add(label);
          }
        }
      }
      if (tokens.advanceExact(doc)) {
        for (int i = 0; i < tokens.docValueCount(); i++) {
          this.cancellationCheck.run();
          long ord = tokens.nextOrd();
          @Var var label = tokenLabels.get(ord);
          if (label == null) {
            label = BytesRef.deepCopyOf(tokens.lookupOrd(ord));
            tokenLabels.put(ord, label);
          }
          if (label.length > 0) {
            labels.add(label);
          }
        }
      }
      for (var label : labels) {
        this.termCounts.merge(label, 1L, Long::sum);
      }
    }
  }

  @Override
  public FacetResult getTopChildren(int topN, String dim, String... path) throws IOException {
    validateTopN(topN);
    validateDim(dim);

    List<Map.Entry<BytesRef, Long>> sorted = new ArrayList<>(this.termCounts.entrySet());
    // Tie-break by Lucene ordinal order (unsigned UTF-8), not Java String order.
    sorted.sort(
        Comparator.comparingLong((Map.Entry<BytesRef, Long> entry) -> entry.getValue())
            .reversed()
            .thenComparing(Map.Entry::getKey));

    int resultCount = Math.min(topN, sorted.size());
    LabelAndValue[] labelValues = new LabelAndValue[resultCount];
    for (int i = 0; i < resultCount; i++) {
      this.cancellationCheck.run();
      Map.Entry<BytesRef, Long> entry = sorted.get(i);
      labelValues[i] = new LabelAndValue(entry.getKey().utf8ToString(), entry.getValue());
    }
    return new FacetResult(
        this.dim, new String[0], totalCount(), labelValues, this.termCounts.size());
  }

  @Override
  public FacetResult getAllChildren(String dim, String... path) throws IOException {
    validateDim(dim);

    List<Map.Entry<BytesRef, Long>> sorted = new ArrayList<>(this.termCounts.entrySet());
    sorted.sort(Map.Entry.comparingByKey());

    LabelAndValue[] labelValues = new LabelAndValue[sorted.size()];
    for (int i = 0; i < sorted.size(); i++) {
      this.cancellationCheck.run();
      Map.Entry<BytesRef, Long> entry = sorted.get(i);
      labelValues[i] = new LabelAndValue(entry.getKey().utf8ToString(), entry.getValue());
    }
    return new FacetResult(
        this.dim, new String[0], totalCount(), labelValues, this.termCounts.size());
  }

  @Override
  public Number getSpecificValue(String dim, String... path) throws IOException {
    if (path.length != 1) {
      throw new IllegalArgumentException("path must be length=1");
    }
    return this.termCounts.getOrDefault(new BytesRef(path[0]), 0L);
  }

  @Override
  public List<FacetResult> getAllDims(int topN) throws IOException {
    validateTopN(topN);
    return List.of(getTopChildren(topN, this.dim));
  }

  private long totalCount() {
    return this.termCounts.values().stream().mapToLong(Long::longValue).sum();
  }

  private void validateDim(String queriedDim) {
    if (!queriedDim.equals(this.dim)) {
      throw new IllegalArgumentException(
          "invalid dim \"" + queriedDim + "\"; should be \"" + this.dim + "\"");
    }
  }
}
