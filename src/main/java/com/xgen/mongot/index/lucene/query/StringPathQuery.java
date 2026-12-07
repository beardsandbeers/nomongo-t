package com.xgen.mongot.index.lucene.query;

import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.context.SearchQueryFactoryContext;
import com.xgen.mongot.index.lucene.query.util.LucenePath;
import com.xgen.mongot.index.path.string.StringPath;
import com.xgen.mongot.index.path.string.UnresolvedStringPath;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.functionalinterfaces.CheckedFunction;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.MultiPhraseQuery;
import org.apache.lucene.search.PhraseQuery;
import org.apache.lucene.search.Query;

class StringPathQuery {

  private final String query;
  private final StringPath path;
  private final Optional<String> physical;

  /** All pairs of paths and queries. */
  static Stream<StringPathQuery> resolveAndProduct(
      SingleQueryContext context, List<UnresolvedStringPath> paths, List<String> queries) {
    var resolved =
        resolveAndProduct(context.getIndexReader(), context.getEmbeddedRoot(), paths, queries);
    return context.computed().isEmpty()
        ? resolved
        : resolved.filter(
            p ->
                !context
                    .computed()
                    .get()
                    .hides(p.path.getBaseFieldPath(), context.getEmbeddedRoot()));
  }

  static Stream<StringPathQuery> resolveAndProduct(
      IndexReader indexReader,
      Optional<FieldPath> embeddedRoot,
      List<UnresolvedStringPath> path,
      List<String> query) {
    List<StringPath> stringPaths = LucenePath.resolveStringPaths(indexReader, path, embeddedRoot);
    return product(stringPaths, query);
  }

  static Stream<StringPathQuery> resolvedProduct(List<StringPath> paths, List<String> query) {
    return product(paths, query);
  }

  /** All pairs of paths and queries. */
  static Stream<StringPathQuery> product(Collection<StringPath> paths, Collection<String> queries) {
    return queries.stream().flatMap(q -> paths.stream().map(p -> new StringPathQuery(q, p)));
  }

  StringPathQuery(String query, StringPath path) {
    this(query, path, Optional.empty());
  }

  private StringPathQuery(String query, StringPath path, Optional<String> physical) {
    this.path = path;
    this.query = query;
    this.physical = physical;
  }

  String fieldName(Optional<FieldPath> root) {
    return this.physical.orElseGet(
        () -> FieldName.getLuceneFieldNameForStringPath(this.path, root));
  }

  StringPathQuery forField(String name) {
    return new StringPathQuery(this.query, this.path, Optional.of(name));
  }

  Query acrossFields(
      SearchQueryFactoryContext context,
      Optional<FieldPath> root,
      boolean positions,
      CheckedFunction<StringPathQuery, ? extends Query, InvalidQueryException> build)
      throws InvalidQueryException {
    return acrossOptionalFields(context, root, positions, field -> Optional.of(build.apply(field)))
        .orElseGet(MatchNoDocsQuery::new);
  }

  Optional<Query> acrossOptionalFields(
      SearchQueryFactoryContext context,
      Optional<FieldPath> root,
      boolean positions,
      CheckedFunction<StringPathQuery, Optional<Query>, InvalidQueryException> build)
      throws InvalidQueryException {
    var fields = context.stringFields(this.path, root, positions);
    if (fields.size() == 1 && fields.getFirst().equals(fieldName(root))) {
      return build.apply(this);
    }
    var queries = new ArrayList<Query>();
    var withPositions = positions ? fields : context.stringFields(this.path, root, true);
    for (String field : fields) {
      build
          .apply(forField(field))
          .ifPresent(
              q -> queries.add(withPositions.contains(field) ? q : withoutPositionalClauses(q)));
    }
    return queries.isEmpty() ? Optional.empty() : Optional.of(combineFields(queries));
  }

  /** Term branches of a synonym graph can match docs-only postings. Phrase branches cannot. */
  private static Query withoutPositionalClauses(Query query) {
    return switch (query) {
      case PhraseQuery ignored -> new MatchNoDocsQuery();
      case MultiPhraseQuery ignored -> new MatchNoDocsQuery();
      case BooleanQuery bool -> {
        var builder =
            new BooleanQuery.Builder()
                .setMinimumNumberShouldMatch(bool.getMinimumNumberShouldMatch());
        bool.forEach(
            clause -> builder.add(withoutPositionalClauses(clause.query()), clause.occur()));
        yield builder.build();
      }
      case BoostQuery boost ->
          new BoostQuery(withoutPositionalClauses(boost.getQuery()), boost.getBoost());
      case DisjunctionMaxQuery best ->
          new DisjunctionMaxQuery(
              best.getDisjuncts().stream().map(StringPathQuery::withoutPositionalClauses).toList(),
              best.getTieBreakerMultiplier());
      default -> query;
    };
  }

  // Analyze each physical field with its logical analyzer. Keep ALL/ANY and their required
  // clauses outside the disjunction across layouts; phrases remain a single-field predicate.
  static Query combineFields(List<Query> queries) {
    if (queries.isEmpty()) {
      return new MatchNoDocsQuery();
    }
    if (queries.size() == 1) {
      return queries.getFirst();
    }
    if (queries.getFirst() instanceof BooleanQuery first
        && queries.stream()
            .allMatch(
                query ->
                    query instanceof BooleanQuery other
                        && other.getMinimumNumberShouldMatch()
                            == first.getMinimumNumberShouldMatch()
                        && other.clauses().stream()
                            .map(BooleanClause::occur)
                            .toList()
                            .equals(first.clauses().stream().map(BooleanClause::occur).toList()))) {
      var combined =
          new BooleanQuery.Builder()
              .setMinimumNumberShouldMatch(first.getMinimumNumberShouldMatch());
      for (int i = 0; i < first.clauses().size(); i++) {
        int position = i;
        combined.add(
            combineFields(
                queries.stream()
                    .map(query -> ((BooleanQuery) query).clauses().get(position).query())
                    .toList()),
            first.clauses().get(i).occur());
      }
      return combined.build();
    }
    return new DisjunctionMaxQuery(queries, 0f);
  }

  public StringPath getPath() {
    return this.path;
  }

  public String getQuery() {
    return this.query;
  }
}
