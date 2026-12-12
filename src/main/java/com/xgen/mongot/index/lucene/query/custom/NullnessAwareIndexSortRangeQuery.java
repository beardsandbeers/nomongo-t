package com.xgen.mongot.index.lucene.query.custom;

import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafMetaData;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.FilterWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.IndexSortSortedNumericDocValuesRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.Weight;
import org.jetbrains.annotations.Nullable;

/**
 * Uses Lucene's sorted numeric range query on leaves whose primary native sort orders the queried
 * column. A genuine int64/date nullness companion can precede that column. Mixed index sort fields
 * persist their user-supplied names, which can coincide with either internal name.
 */
public final class NullnessAwareIndexSortRangeQuery extends Query {

  private final IndexSortSortedNumericDocValuesRangeQuery delegate;
  private final Optional<String> primaryNullnessField;

  /**
   * Whether the sorted index was detected speeding up the range query on at least one segment. It
   * is written only when Explain is active.
   *
   * <p>Asymmetric, and deliberately best-effort: {@code true} means the fast path definitely ran,
   * while {@code false} only means it was not detected and is not proof that it did not run. Lucene
   * exposes no direct signal, so detection infers it from the optimized scorer's cost differing
   * from the fallback's. Known false negatives: the two costs coincide (a range spanning a whole
   * segment yields {@code maxDoc} from both the dense iterator and the fallback's estimate), no
   * fallback supplier exists to compare against, and count-only queries that never call {@code
   * scorerSupplier}.
   *
   * <p>This is a mutable state which can be modified from concurrent segments query execution so
   * marking it volatile for thread safety.
   */
  private volatile boolean useIndexSort;

  public NullnessAwareIndexSortRangeQuery(
      IndexSortSortedNumericDocValuesRangeQuery delegate, Optional<String> primaryNullnessField) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
    this.primaryNullnessField = primaryNullnessField;
  }

  @Override
  public Query rewrite(IndexSearcher indexSearcher) throws IOException {
    Query rewritten = this.delegate.rewrite(indexSearcher);
    if (rewritten == this.delegate) {
      return this;
    }
    // The delegate can rewrite itself into a different query type entirely (e.g. a
    // FieldExistsQuery or MatchAllDocsQuery for unbounded ranges). Those don't consult index sort
    // metadata at all, so there's nothing left for this wrapper to do; only re-wrap if it rewrote
    // into another instance of the same class.
    if (rewritten instanceof IndexSortSortedNumericDocValuesRangeQuery rewrittenDelegate) {
      return new NullnessAwareIndexSortRangeQuery(rewrittenDelegate, this.primaryNullnessField);
    }
    return rewritten;
  }

  @Override
  public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
      throws IOException {
    Weight fallback = this.delegate.getFallbackQuery().createWeight(searcher, scoreMode, boost);
    if (this.primaryNullnessField.isEmpty()) {
      return fallback;
    }
    Weight optimized = this.delegate.createWeight(searcher, scoreMode, boost);
    boolean explain = Explain.getQueryInfo().isPresent();

    // Per-document matches and explanations use the ordinary range too. FilterWeight forwards
    // them directly to its inner weight, independently of scorerSupplier.
    return new FilterWeight(this, fallback) {
      @Override
      @Nullable
      public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
        LeafReaderContext sorted = sortedContext(context, false);
        if (sorted == null) {
          return fallback.scorerSupplier(context);
        }
        ScorerSupplier scorer = optimized.scorerSupplier(sorted);
        if (explain && scorer != null) {
          ScorerSupplier ordinary = fallback.scorerSupplier(context);
          if (ordinary != null && scorer.cost() != ordinary.cost()) {
            NullnessAwareIndexSortRangeQuery.this.useIndexSort = true;
          }
        }
        return scorer;
      }

      @Override
      public int count(LeafReaderContext context) throws IOException {
        LeafReaderContext sorted = sortedContext(context, true);
        return sorted == null ? fallback.count(context) : optimized.count(sorted);
      }
    };
  }

  @Nullable
  private LeafReaderContext sortedContext(LeafReaderContext context, boolean counting)
      throws IOException {
    LeafReader reader = context.reader();
    Sort sort = reader.getMetaData().sort();
    if (sort == null) {
      return null;
    }
    SortField[] fields = sort.getSort();
    boolean unprefixed = isNativeLong(fields[0], this.delegate.getField());
    boolean prefixed =
        fields.length >= 2
            && isNativeLong(fields[0], this.primaryNullnessField.orElseThrow())
            && isNativeLong(fields[1], this.delegate.getField())
            && fields[0].getReverse() == fields[1].getReverse();
    if (!unprefixed && !prefixed) {
      return null;
    }
    var points = reader.getPointValues(this.delegate.getField());
    if (points == null || points.size() != points.getDocCount()) {
      return null;
    }
    // Count's doc-values binary search includes missing documents. A nullness prefix or a block
    // sort only guarantees the order of the documents carrying this column.
    if (counting
        && (prefixed || reader.getMetaData().hasBlocks())
        && points.getDocCount() != reader.maxDoc()) {
      return null;
    }
    return unprefixed
        ? context
        : new PrimarySortLeafReader(reader, new Sort(fields[1])).getContext();
  }

  private static boolean isNativeLong(SortField field, String name) {
    return field instanceof SortedNumericSortField numeric
        && numeric.getNumericType() == SortField.Type.LONG
        && name.equals(numeric.getField());
  }

  @Override
  public String toString(String field) {
    return "NullnessAwareIndexSortRangeQuery(" + this.delegate.toString(field) + ")";
  }

  @Override
  public void visit(QueryVisitor visitor) {
    // getSubVisitor is required to register THIS query as a node in the Explain tree.
    // This will enable LuceneQuerySpecificationCreator dispatch to this query's own spec so
    // useIndexSort can be emitted.
    this.delegate.visit(visitor.getSubVisitor(BooleanClause.Occur.MUST, this));
  }

  @Override
  public boolean equals(Object obj) {
    return sameClassAs(obj)
        && this.delegate.equals(((NullnessAwareIndexSortRangeQuery) obj).delegate)
        && this.primaryNullnessField.equals(
            ((NullnessAwareIndexSortRangeQuery) obj).primaryNullnessField);
  }

  @Override
  public int hashCode() {
    return Objects.hash(classHash(), this.delegate, this.primaryNullnessField);
  }

  /**
   * Whether the sorted index was detected speeding up the range query on at least one segment. Only
   * meaningful when Explain is active. {@code true} is definitive; {@code false} means "not
   * detected" and can be a false negative -- see {@link #useIndexSort}.
   */
  public boolean useIndexSort() {
    return this.useIndexSort;
  }

  /** Exposes the verified value column as Lucene's primary sort field. */
  private static final class PrimarySortLeafReader extends FilterLeafReader {
    private final LeafMetaData metaData;

    PrimarySortLeafReader(LeafReader in, Sort sort) {
      super(in);
      LeafMetaData real = in.getMetaData();
      this.metaData =
          new LeafMetaData(real.createdVersionMajor(), real.minVersion(), sort, real.hasBlocks());
    }

    @Override
    public LeafMetaData getMetaData() {
      return this.metaData;
    }

    // Both cache helpers return null: this is a short-lived, per-call wrapper that alters
    // getMetaData(), matching the documented null-return case on both CacheHelper javadocs
    // ("short-lived wrappers that alter the content of the wrapped reader"). No caching benefit is
    // lost by doing so - this reader is constructed fresh per scorerSupplier() call and never
    // reused across segments or searches, so there's nothing worth caching against its identity.
    @Override
    @Nullable
    public CacheHelper getCoreCacheHelper() {
      return null;
    }

    @Override
    @Nullable
    public CacheHelper getReaderCacheHelper() {
      return null;
    }
  }
}
