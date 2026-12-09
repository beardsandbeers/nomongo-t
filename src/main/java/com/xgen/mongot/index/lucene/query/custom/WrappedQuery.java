package com.xgen.mongot.index.lucene.query.custom;

import com.google.common.annotations.VisibleForTesting;
import com.xgen.mongot.util.FieldPath;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;

/**
 * A {@code WrappedQuery} is an object tying a Lucene {@link Query}, and the query path that mongot
 * Operator originated from. This class is used to wrap all Lucene queries other than the KNN and
 * ENN queries.
 *
 * <p>The goal of WrappedQuery is to associate a Lucene query with the query path that it came from,
 * so that we can display information about an Operator with that of a lucene Query in a
 * QueryExplainInformation. It is possible for the wrapped lucene query to be rewritten and if there
 * are any sub queries inside the rewritten query, that will not be wrapped. Only the top level
 * query is wrapped again.
 */
public class WrappedQuery extends Query {

  private final Query query;
  private final Optional<FieldPath> operatorPath;
  private final boolean distinguishOccurrence;

  @VisibleForTesting
  public WrappedQuery(Query query) {
    this(query, Optional.empty());
  }

  public WrappedQuery(Query query, Optional<FieldPath> operatorPath) {
    this(query, operatorPath, false);
  }

  public WrappedQuery(
      Query query, Optional<FieldPath> operatorPath, boolean distinguishOccurrence) {
    this.query = query;
    this.operatorPath = operatorPath;
    this.distinguishOccurrence = distinguishOccurrence;
  }

  public WrappedQuery withQuery(Query query) {
    return new WrappedQuery(query, this.operatorPath, this.distinguishOccurrence);
  }

  /**
   * Return this query as an {@code Optional<WrappedQuery>} if it is one - otherwise return an empty
   * optional.
   */
  public static Optional<WrappedQuery> asWrapped(Query query) {
    return query instanceof WrappedQuery wrappedQuery
        ? Optional.of(wrappedQuery)
        : Optional.empty();
  }

  @Override
  public String toString(String field) {
    return "(Wrapped (" + this.query.toString(field) + "))";
  }

  @Override
  public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost)
      throws IOException {
    return this.query.createWeight(searcher, scoreMode, boost);
  }

  @Override
  public Query rewrite(IndexSearcher searcher) throws IOException {
    Query rewrittenQuery = this.query.rewrite(searcher);
    if (!Objects.equals(this.query, rewrittenQuery)) {
      return withQuery(rewrittenQuery);
    }

    return this;
  }

  @Override
  public void visit(QueryVisitor visitor) {
    this.query.visit(visitor.getSubVisitor(BooleanClause.Occur.MUST, this));
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (obj == null || getClass() != obj.getClass()) {
      return false;
    }
    WrappedQuery other = (WrappedQuery) obj;
    // BooleanQuery visits a single representative of equal clauses. After a facet rewrite,
    // equal authored siblings must each retain their own explain path.
    return this.query.equals(other.query)
        && this.distinguishOccurrence == other.distinguishOccurrence
        && (!this.distinguishOccurrence || this.operatorPath.equals(other.operatorPath));
  }

  @Override
  public int hashCode() {
    return this.distinguishOccurrence
        ? Objects.hash(this.query, this.operatorPath)
        : Objects.hash(this.query);
  }

  public Query getQuery() {
    return this.query;
  }

  public Optional<FieldPath> getOperatorPath() {
    return this.operatorPath;
  }
}
