package com.xgen.mongot.index.lucene.streaming;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.lucene.query.custom.WrappedQuery;
import com.xgen.mongot.index.lucene.query.util.DisableBulkScorerQuery;
import com.xgen.mongot.index.query.DeadlineExceededException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.DisiWrapper;
import org.apache.lucene.search.DisjunctionDISIApproximation;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.jetbrains.annotations.Nullable;

/** Membership of an ascending batch of leaf-local IDs. Iterators are fresh for each batch. */
interface CandidateFilter {
  int MAX_TERM_ITERATORS = 16;

  void test(int[] docs, boolean[] matches) throws IOException;

  CandidateFilter ALL = (docs, matches) -> Arrays.fill(matches, true);
  CandidateFilter NONE = (docs, matches) -> Arrays.fill(matches, false);

  /** Remove wrappers that only affect scoring, execution strategy or explain attribution. */
  static @Nullable Query unwrap(@Nullable Query query) {
    return switch (query) {
      case BoostQuery q -> unwrap(q.getQuery());
      case ConstantScoreQuery q -> unwrap(q.getQuery());
      case WrappedQuery q -> unwrap(q.getQuery());
      case DisableBulkScorerQuery q -> unwrap(q.innerQuery());
      case null, default -> query;
    };
  }

  /** A cheap superset small enough to check exhaustively, or null when the size is unknown. */
  static @Nullable DocIdSetIterator smallLead(
      LeafReaderContext leaf, @Nullable Query query, int limit, QueryTimeout timeout)
      throws IOException {
    return postingsLead(leaf, query, limit, timeout, false);
  }

  /** Counting visits the whole intersection and benefits from the rarest required term. */
  static @Nullable DocIdSetIterator postingsLead(
      LeafReaderContext leaf,
      @Nullable Query filter,
      int limit,
      QueryTimeout timeout,
      boolean chooseCheapest)
      throws IOException {
    if (timeout.shouldExit()) {
      throw new DeadlineExceededException();
    }
    var query = unwrap(filter);
    if (query instanceof MatchNoDocsQuery) {
      return DocIdSetIterator.empty();
    }
    if (query instanceof IndexOrDocValuesQuery q) {
      return postingsLead(leaf, q.getIndexQuery(), limit, timeout, chooseCheapest);
    }
    if (query instanceof TermQuery q && leaf.reader().docFreq(q.getTerm()) <= limit) {
      var postings = leaf.reader().postings(q.getTerm(), PostingsEnum.NONE);
      return postings == null ? DocIdSetIterator.empty() : postings;
    }
    if (chooseCheapest && query instanceof TermInSetQuery q) {
      return termSetLead(leaf, q, limit, timeout);
    }
    if (query instanceof BooleanQuery q) {
      @Var DocIdSetIterator best = null;
      for (var clause : q) {
        if (timeout.shouldExit()) {
          throw new DeadlineExceededException();
        }
        if (clause.isRequired()) {
          int maxCost = best == null ? limit : (int) Math.min(limit, best.cost() - 1);
          var lead = postingsLead(leaf, clause.query(), maxCost, timeout, chooseCheapest);
          if (lead != null) {
            if (!chooseCheapest || lead.cost() == 0) {
              return lead;
            }
            best = lead;
          }
        }
      }
      return best;
    }
    return null;
  }

  private static @Nullable DocIdSetIterator termSetLead(
      LeafReaderContext leaf, TermInSetQuery query, int limit, QueryTimeout timeout)
      throws IOException {
    var terms = leaf.reader().terms(query.getField());
    if (terms == null) {
      return DocIdSetIterator.empty();
    }
    var dictionary = terms.iterator();
    var requested = query.getBytesRefIterator();
    var postings = new ArrayList<DisiWrapper>();
    @Var long cost = 0;
    @Var int checked = 0;
    for (BytesRef term; (term = requested.next()) != null; ) {
      if ((checked++ & 255) == 0 && timeout.shouldExit()) {
        throw new DeadlineExceededException();
      }
      if (!dictionary.seekExact(term)) {
        continue;
      }
      cost += dictionary.docFreq();
      // Only retain a bounded set of postings and use it when its total work beats a vector scan.
      if (postings.size() >= MAX_TERM_ITERATORS || cost > limit) {
        return null;
      }
      var scorer =
          new ConstantScoreScorer(
              0f, ScoreMode.COMPLETE_NO_SCORES, dictionary.postings(null, PostingsEnum.NONE));
      postings.add(new DisiWrapper(scorer, false));
    }
    return postings.isEmpty()
        ? DocIdSetIterator.empty()
        : DisjunctionDISIApproximation.of(postings, Long.MAX_VALUE);
  }

  static CandidateFilter compile(
      IndexSearcher searcher, LeafReaderContext leaf, @Nullable Query query) throws IOException {
    return compile(searcher, leaf, query, null);
  }

  static CandidateFilter compile(
      IndexSearcher searcher,
      LeafReaderContext leaf,
      @Nullable Query query,
      @Nullable DeepStreamMemory memory)
      throws IOException {
    return compile(searcher, leaf, query, memory, false);
  }

  static CandidateFilter compile(
      IndexSearcher searcher,
      LeafReaderContext leaf,
      @Nullable Query filter,
      @Nullable DeepStreamMemory memory,
      boolean cachePointRanges)
      throws IOException {
    var query = unwrap(filter);
    if (query == null || query instanceof MatchAllDocsQuery) {
      return ALL;
    }
    if (query instanceof MatchNoDocsQuery) {
      return NONE;
    }
    if (query instanceof BooleanQuery q) {
      return compound(searcher, leaf, q, memory, cachePointRanges);
    }
    if (query instanceof IndexOrDocValuesQuery q) {
      if (q.getIndexQuery() instanceof PointRangeQuery) {
        return iterator(searcher, leaf, q.getRandomAccessQuery());
      }
      return compile(searcher, leaf, q.getIndexQuery(), memory, cachePointRanges);
    }
    if (query instanceof TermQuery || query instanceof FieldExistsQuery) {
      return iterator(searcher, leaf, query);
    }
    if (query instanceof TermInSetQuery terms) {
      if (memory != null && terms.getTermsCount() > MAX_TERM_ITERATORS) {
        return termSetMembership(searcher, leaf, terms, memory);
      }
      var clauses = new ArrayList<CandidateFilter>();
      var it = terms.getBytesRefIterator();
      for (BytesRef term; (term = it.next()) != null; ) {
        // The iterator reuses its BytesRef. Lucene's Term constructor takes an owned copy.
        // Each leaf retains that copy and its weight until the cursor closes.
        if (memory != null) {
          memory.reserve(512L + term.length);
        }
        clauses.add(iterator(searcher, leaf, new TermQuery(new Term(terms.getField(), term))));
      }
      return (docs, matches) -> {
        boolean[] scratch = new boolean[docs.length];
        Arrays.fill(matches, false);
        for (var clause : clauses) {
          clause.test(docs, scratch);
          for (int i = 0; i < docs.length; i++) {
            matches[i] |= scratch[i];
          }
        }
      };
    }
    if (query instanceof PointRangeQuery p) {
      return PointRangeMembership.compile(
          leaf.reader(), p, searcher.getTimeout(), cachePointRanges ? memory : null);
    }
    throw new IllegalArgumentException(
        "Streaming does not support candidate membership for " + query);
  }

  /** Keep one bit per document instead of retaining a Lucene weight for each term. */
  private static CandidateFilter termSetMembership(
      IndexSearcher searcher, LeafReaderContext leaf, TermInSetQuery query, DeepStreamMemory memory)
      throws IOException {
    var terms = leaf.reader().terms(query.getField());
    if (terms == null) {
      return NONE;
    }
    int maxDoc = leaf.reader().maxDoc();
    memory.reserve(64L + Long.BYTES * (long) FixedBitSet.bits2words(maxDoc));
    var members = new FixedBitSet(maxDoc);
    var dictionary = terms.iterator();
    var requested = query.getBytesRefIterator();
    var timeout = searcher.getTimeout();
    @Var PostingsEnum postings = null;
    @Var BytesRef indexed = null;
    @Var int work = 0;
    for (BytesRef term; (term = requested.next()) != null; ) {
      if ((work++ & 255) == 0 && timeout != null && timeout.shouldExit()) {
        throw new DeadlineExceededException();
      }
      if (indexed == null || indexed.compareTo(term) < 0) {
        if (dictionary.seekCeil(term) == TermsEnum.SeekStatus.END) {
          break;
        }
        indexed = dictionary.term();
      }
      if (indexed.equals(term)) {
        postings = dictionary.postings(postings, PostingsEnum.NONE);
        for (int doc = postings.nextDoc();
            doc != DocIdSetIterator.NO_MORE_DOCS;
            doc = postings.nextDoc()) {
          if ((work++ & 255) == 0 && timeout != null && timeout.shouldExit()) {
            throw new DeadlineExceededException();
          }
          members.set(doc);
        }
      }
    }
    return (docs, matches) -> {
      for (int i = 0; i < docs.length; i++) {
        matches[i] = members.get(docs[i]);
      }
    };
  }

  private static CandidateFilter iterator(IndexSearcher searcher, LeafReaderContext leaf, Query q)
      throws IOException {
    var weight = searcher.rewrite(q).createWeight(searcher, ScoreMode.COMPLETE_NO_SCORES, 1);
    return (docs, matches) -> {
      var scorer = weight.scorer(leaf);
      Arrays.fill(matches, false);
      if (scorer == null) {
        return;
      }
      var twoPhase = scorer.twoPhaseIterator();
      var it = twoPhase == null ? scorer.iterator() : twoPhase.approximation();
      for (int i = 0; i < docs.length; i++) {
        if (it.docID() < docs[i]) {
          it.advance(docs[i]);
        }
        matches[i] = it.docID() == docs[i] && (twoPhase == null || twoPhase.matches());
      }
    };
  }

  private static CandidateFilter compound(
      IndexSearcher searcher,
      LeafReaderContext leaf,
      BooleanQuery q,
      @Nullable DeepStreamMemory memory,
      boolean cachePointRanges)
      throws IOException {
    record Clause(BooleanClause.Occur occur, CandidateFilter filter) {}

    // Each child retains a clause, a membership predicate and potentially a leaf-local weight.
    // Charge before constructing them; nested Boolean queries charge their own children.
    if (memory != null) {
      memory.reserve(512L * q.clauses().size());
    }
    List<Clause> clauses = new ArrayList<>(q.clauses().size());
    @Var boolean required = false;
    var timeout = searcher.getTimeout();
    for (var c : q) {
      if ((clauses.size() & 255) == 0 && timeout != null && timeout.shouldExit()) {
        throw new DeadlineExceededException();
      }
      clauses.add(
          new Clause(c.occur(), compile(searcher, leaf, c.query(), memory, cachePointRanges)));
      required |= c.isRequired();
    }
    int minimum = Math.max(q.getMinimumNumberShouldMatch(), required ? 0 : 1);
    return (docs, matches) -> {
      boolean[] scratch = new boolean[docs.length];
      int[] should = new int[docs.length];
      Arrays.fill(matches, true);
      for (int clause = 0; clause < clauses.size(); clause++) {
        if ((clause & 255) == 0 && timeout != null && timeout.shouldExit()) {
          throw new DeadlineExceededException();
        }
        Clause c = clauses.get(clause);
        c.filter.test(docs, scratch);
        for (int i = 0; i < docs.length; i++) {
          switch (c.occur) {
            case MUST, FILTER -> matches[i] &= scratch[i];
            case MUST_NOT -> matches[i] &= !scratch[i];
            case SHOULD -> {
              if (scratch[i]) {
                should[i]++;
              }
            }
          }
        }
      }
      for (int i = 0; i < docs.length; i++) {
        matches[i] &= should[i] >= minimum;
      }
    };
  }
}
