package com.xgen.mongot.index.lucene.query;

import com.xgen.mongot.index.lucene.query.MoreLikeThisQueryFactory.TermSelection;
import com.xgen.mongot.index.query.ReturnScope;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.synonym.SynonymRegistry;
import com.xgen.mongot.util.FieldPath;
import java.util.Map;
import java.util.Optional;
import org.apache.lucene.index.IndexReader;

class SingleQueryContext {

  enum QueryAssociation {
    WITH_OPERATOR,
    NONE
  }

  private final IndexReader indexReader;
  private final QueryAssociation queryAssociation;
  private final Optional<FieldPath> operatorPath;
  private final Optional<FieldPath> embeddedRoot;
  private final Optional<TermSelection> termSelection;
  private final Optional<ComputedBinding> computed;
  private final boolean allowPredicateRewrite;
  private final Optional<Map<Operator, Optional<FieldPath>>> sourcePaths;

  SingleQueryContext withSourcePaths(Map<Operator, Optional<FieldPath>> paths) {
    return new SingleQueryContext(
        this.indexReader,
        this.queryAssociation,
        this.operatorPath,
        this.embeddedRoot,
        this.termSelection,
        this.computed,
        this.allowPredicateRewrite,
        this.synonyms,
        Optional.of(paths));
  }

  boolean hasAuthoredPaths() {
    return this.sourcePaths.isPresent();
  }

  Optional<FieldPath> authoredPath(Operator operator) {
    return this.sourcePaths.isPresent()
        ? this.sourcePaths.get().getOrDefault(operator, Optional.empty())
        : this.operatorPath;
  }

  final Optional<SynonymRegistry.Lookup> synonyms;

  SingleQueryContext withSynonyms(Optional<SynonymRegistry.Lookup> lookup) {
    return new SingleQueryContext(
        this.indexReader,
        this.queryAssociation,
        this.operatorPath,
        this.embeddedRoot,
        this.termSelection,
        this.computed,
        this.allowPredicateRewrite,
        lookup,
        this.sourcePaths);
  }

  Optional<ComputedBinding> computed() {
    return this.computed;
  }

  SingleQueryContext withComputed(Optional<ComputedBinding> fields) {
    return new SingleQueryContext(
        this.indexReader,
        this.queryAssociation,
        this.operatorPath,
        this.embeddedRoot,
        this.termSelection,
        fields,
        this.allowPredicateRewrite,
        this.synonyms,
        this.sourcePaths);
  }

  boolean allowsPredicateRewrite() {
    return this.allowPredicateRewrite;
  }

  /** A sibling's reached error must survive request, leaf and dictionary rewrites. */
  SingleQueryContext withoutPredicateRewrites() {
    if (!this.allowPredicateRewrite || this.computed.isEmpty()) {
      return this;
    }
    return new SingleQueryContext(
        this.indexReader,
        this.queryAssociation,
        this.operatorPath,
        this.embeddedRoot,
        this.termSelection,
        this.computed,
        false,
        this.synonyms,
        this.sourcePaths);
  }

  SingleQueryContext atDocumentRoot() {
    return new SingleQueryContext(
        this.indexReader,
        QueryAssociation.NONE,
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        this.computed,
        this.allowPredicateRewrite,
        this.synonyms,
        this.sourcePaths);
  }

  SingleQueryContext(
      IndexReader indexReader,
      QueryAssociation queryAssociation,
      Optional<FieldPath> operatorPath,
      Optional<FieldPath> embeddedRoot) {
    this(
        indexReader,
        queryAssociation,
        operatorPath,
        embeddedRoot,
        Optional.empty(),
        Optional.empty(),
        true,
        Optional.empty(),
        Optional.empty());
  }

  private SingleQueryContext(
      IndexReader indexReader,
      QueryAssociation queryAssociation,
      Optional<FieldPath> operatorPath,
      Optional<FieldPath> embeddedRoot,
      Optional<TermSelection> termSelection,
      Optional<ComputedBinding> computed,
      boolean allowPredicateRewrite,
      Optional<SynonymRegistry.Lookup> synonyms,
      Optional<Map<Operator, Optional<FieldPath>>> sourcePaths) {
    this.sourcePaths = sourcePaths;
    this.synonyms = synonyms;
    this.allowPredicateRewrite = allowPredicateRewrite;
    this.computed = computed;
    this.indexReader = indexReader;
    this.queryAssociation = queryAssociation;
    this.operatorPath = operatorPath;
    this.embeddedRoot = embeddedRoot;
    this.termSelection = termSelection;
  }

  static SingleQueryContext createQueryRoot(IndexReader indexReader) {
    return new SingleQueryContext(
        indexReader, QueryAssociation.NONE, Optional.empty(), Optional.empty());
  }

  static SingleQueryContext createQueryRootWithReturnScope(
      IndexReader indexReader, Optional<ReturnScope> returnScope) {
    return new SingleQueryContext(
        indexReader, QueryAssociation.NONE, Optional.empty(), returnScope.map(ReturnScope::path));
  }

  static SingleQueryContext createExplainRoot(IndexReader indexReader) {
    return new SingleQueryContext(
        indexReader, QueryAssociation.WITH_OPERATOR, Optional.empty(), Optional.empty());
  }

  static SingleQueryContext createExplainRootWithReturnScope(
      IndexReader indexReader, Optional<ReturnScope> returnScope) {
    return new SingleQueryContext(
        indexReader,
        QueryAssociation.WITH_OPERATOR,
        Optional.empty(),
        returnScope.map(ReturnScope::path));
  }

  SingleQueryContext withEmbeddedRoot(FieldPath embeddedRoot) {
    return new SingleQueryContext(
        this.indexReader,
        this.queryAssociation,
        this.operatorPath,
        Optional.of(embeddedRoot),
        this.termSelection,
        this.computed,
        this.allowPredicateRewrite,
        this.synonyms,
        this.sourcePaths);
  }

  SingleQueryContext withOperatorPath(Optional<FieldPath> operatorPath) {
    return new SingleQueryContext(
        this.indexReader,
        this.queryAssociation,
        operatorPath,
        this.embeddedRoot,
        this.termSelection,
        this.computed,
        this.allowPredicateRewrite,
        this.synonyms,
        this.sourcePaths);
  }

  SingleQueryContext withTermSelection(Optional<TermSelection> termSelection) {
    return new SingleQueryContext(
        this.indexReader,
        this.queryAssociation,
        this.operatorPath,
        this.embeddedRoot,
        termSelection,
        this.computed,
        this.allowPredicateRewrite,
        this.synonyms,
        this.sourcePaths);
  }

  Optional<TermSelection> getTermSelection() {
    return this.termSelection;
  }

  IndexReader getIndexReader() {
    return this.indexReader;
  }

  QueryAssociation getQueryAssociation() {
    return this.queryAssociation;
  }

  Optional<FieldPath> getOperatorPath() {
    return this.operatorPath;
  }

  Optional<FieldPath> getEmbeddedRoot() {
    return this.embeddedRoot;
  }
}
