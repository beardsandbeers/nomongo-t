package com.xgen.mongot.index.lucene.query;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.util.BitSet;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermState;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.jetbrains.annotations.Nullable;

/** A worker resolves each active normalized term once on its current leaf and column. */
abstract class ComputedTokenLookup {
  private static final ComputedTokenLookup MISSING =
      new ComputedTokenLookup() {
        @Override
        boolean matches(Term term, int doc) {
          return false;
        }
      };

  static ComputedTokenLookup open(
      LeafReader leaf, String field, Function<String, List<Term>> activeTerms) throws IOException {
    if (leaf.getFieldInfos().fieldInfo(field) == null) {
      return MISSING;
    }
    // IndexableFieldFactory writes the same normalized bytes to postings and doc values.
    // Even an unused DocValues iterator can retain a large decoded dictionary per column.
    var indexed = leaf.terms(field);
    return indexed != null
        ? new Indexed(indexed, activeTerms)
        : new Ordinals(leaf, field, activeTerms);
  }

  abstract boolean matches(Term term, int doc) throws IOException;

  private static final class Indexed extends ComputedTokenLookup {
    private final Terms terms;
    private final Function<String, List<Term>> activeTerms;
    private final Map<Term, Optional<Posting>> targets = new IdentityHashMap<>();
    private @Nullable TermsEnum resets;

    Indexed(Terms terms, Function<String, List<Term>> activeTerms) {
      this.terms = terms;
      this.activeTerms = activeTerms;
    }

    private void resolve(String field) throws IOException {
      // Batch nearby terms but discard the iterator after the batch. A seek can decode and
      // retain an entire block of long labels even if the requested term does not exist.
      var dictionary = this.terms.iterator();
      var active = this.activeTerms.apply(field).stream().sorted().toList();
      for (var term : active) {
        if (!this.targets.containsKey(term)) {
          if ((this.targets.size() & 63) == 0) {
            QueryCancellation.check();
          }
          // Publish complete entries only. Cancellation leaves a valid prefix for a retry.
          this.targets.put(
              term,
              dictionary.seekExact(term.bytes())
                  ? Optional.of(
                      new Posting(
                          dictionary.termState(), dictionary.postings(null, PostingsEnum.NONE)))
                  : Optional.empty());
        }
      }
    }

    @Override
    boolean matches(Term term, int doc) throws IOException {
      @Var var target = this.targets.get(term);
      if (target == null) {
        resolve(term.field());
        target = this.targets.get(term);
      }
      return target.isPresent() && target.get().matches(this, term, doc);
    }

    PostingsEnum restart(Term term, TermState state, @Nullable PostingsEnum reuse)
        throws IOException {
      // This iterator only restores saved states. It never searches the dictionary.
      if (this.resets == null) {
        this.resets = this.terms.iterator();
      }
      this.resets.seekExact(term.bytes(), state);
      return this.resets.postings(reuse, PostingsEnum.NONE);
    }
  }

  private static final class Posting extends Window {
    private final TermState state;
    private final Position forward;
    private @Nullable Position behind;
    private @Nullable Position rewind;

    Posting(TermState state, PostingsEnum postings) {
      this.state = state;
      this.forward = new Position(postings);
    }

    boolean matches(Indexed index, Term term, int doc) throws IOException {
      if (doc >= this.forward.from) {
        return this.forward.matches(doc);
      }
      if (remembers(doc)) {
        return result(doc);
      }
      // Never disturb a suspended forward scan. A second consumer can follow it with
      // an arbitrary lag. Further passes over a wide child block rewind only this term.
      if (this.behind == null) {
        this.behind = new Position(index.restart(term, this.state, null));
      }
      if (doc >= this.behind.from) {
        return remember(doc, this.behind.matches(doc));
      }
      if (this.rewind == null || doc < this.rewind.from) {
        var reuse = this.rewind == null ? null : this.rewind.values;
        this.rewind = new Position(index.restart(term, this.state, reuse));
      }
      return remember(doc, this.rewind.matches(doc));
    }
  }

  private static final class Position {
    final PostingsEnum values;
    // The entire gap from the requested doc up to a sparse posting is known to be empty.
    int from = -1;

    Position(PostingsEnum values) {
      this.values = values;
    }

    boolean matches(int doc) throws IOException {
      if (this.values.docID() < doc) {
        this.values.advance(doc);
        this.from = doc;
      }
      return this.values.docID() == doc;
    }
  }

  private static class Window {
    // Two masks cover the last 64 document IDs visited by trailing consumers.
    int latest = -1;
    long known;
    long hits;

    boolean remembers(int doc) {
      return doc <= this.latest
          && this.latest - doc < Long.SIZE
          && (this.known & (1L << (this.latest - doc))) != 0;
    }

    boolean result(int doc) {
      return (this.hits & (1L << (this.latest - doc))) != 0;
    }

    boolean remember(int doc, boolean hit) {
      if (doc > this.latest) {
        int shift = doc - this.latest;
        this.known = shift >= Long.SIZE ? 0 : this.known << shift;
        this.hits = shift >= Long.SIZE ? 0 : this.hits << shift;
        this.latest = doc;
      }
      if (this.latest - doc < Long.SIZE) {
        long bit = 1L << (this.latest - doc);
        this.known |= bit;
        if (hit) {
          this.hits |= bit;
        }
      }
      return hit;
    }
  }

  /** Compatibility for columns with doc values alone. */
  private static final class Ordinals extends ComputedTokenLookup {
    private final LeafReader leaf;
    private final Function<String, List<Term>> activeTerms;
    private Map<Term, Target> targets = new IdentityHashMap<>();
    private final Cursor forward;
    private @Nullable Cursor behind;
    private Target[] ordered = new Target[0];

    Ordinals(LeafReader leaf, String field, Function<String, List<Term>> activeTerms)
        throws IOException {
      this.leaf = leaf;
      this.activeTerms = activeTerms;
      this.forward = new Cursor(leaf, field);
    }

    private void resolve(List<Term> active) throws IOException {
      // Publish only after every lookup succeeds. Cancellation leaves the previous ordering
      // intact. A failed reader operation causes the worker to discard the whole column.
      var resolved = new IdentityHashMap<>(this.targets);
      for (var term : active) {
        if (!this.targets.containsKey(term)) {
          if ((resolved.size() & 63) == 0) {
            QueryCancellation.check();
          }
          resolved.put(term, new Target(this.forward.values.lookupTerm(term.bytes())));
        }
      }
      this.targets = resolved;
      this.ordered =
          this.targets.values().stream()
              .filter(t -> t.ordinal >= 0)
              .sorted(Comparator.comparingLong(t -> t.ordinal))
              .toArray(Target[]::new);
      for (int i = 0; i < this.ordered.length; i++) {
        this.ordered[i].index = i;
      }
      // A late collector may need an ordinal already passed in the current document.
      // Replay that document on demand, retaining the dictionary and both readers.
      this.forward.doc = -1;
      if (this.behind != null) {
        this.behind.doc = -1;
      }
    }

    @Override
    boolean matches(Term term, int doc) throws IOException {
      @Var var target = this.targets.get(term);
      if (target == null) {
        resolve(this.activeTerms.apply(term.field()));
        target = this.targets.get(term);
      }
      if (target.ordinal < 0) {
        return false;
      }
      if (doc >= this.forward.values.docID()) {
        return this.forward.matches(doc, this.ordered, target.index);
      }
      // Keep the leading cursor intact when another consumer revisits a child block
      // or an earlier hit. Repeated passes over the same block share recent answers.
      if (target.remembers(doc)) {
        return target.result(doc);
      }
      if (this.behind == null || doc < this.behind.values.docID()) {
        this.behind = new Cursor(this.leaf, term.field());
      }
      return target.remember(doc, this.behind.matches(doc, this.ordered, target.index));
    }

    private static final class Target extends Window {
      final long ordinal;
      int index;

      Target(long ordinal) {
        this.ordinal = ordinal;
      }
    }

    private static final class Cursor {
      final SortedSetDocValues values;
      final BitSet matched = new BitSet();
      int doc = -1;
      int next;
      int remaining;

      Cursor(LeafReader reader, String field) throws IOException {
        this.values = DocValues.getSortedSet(reader, field);
      }

      boolean matches(int doc, Target[] ordered, int target) throws IOException {
        if (this.doc != doc) {
          this.remaining = this.values.advanceExact(doc) ? this.values.docValueCount() : 0;
          this.next = 0;
          this.matched.clear();
          this.doc = doc;
        }
        // Merge only as far as the requested target. Remember earlier matches using
        // space proportional to query terms, even for arbitrarily large arrays.
        while (this.remaining > 0 && this.next <= target) {
          if ((this.remaining & 1023) == 0) {
            QueryCancellation.check();
          }
          long current = this.values.nextOrd();
          this.remaining--;
          while (this.next < ordered.length && ordered[this.next].ordinal <= current) {
            if (ordered[this.next].ordinal == current) {
              this.matched.set(this.next);
            }
            this.next++;
          }
        }
        return this.matched.get(target);
      }
    }
  }
}
