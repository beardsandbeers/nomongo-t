package com.xgen.mongot.index.query.collectors;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.query.operators.CompoundClause;
import com.xgen.mongot.index.query.operators.CompoundOperator;
import com.xgen.mongot.index.query.operators.EmbeddedDocumentOperator;
import com.xgen.mongot.index.query.operators.EqualsOperator;
import com.xgen.mongot.index.query.operators.ExistsOperator;
import com.xgen.mongot.index.query.operators.InOperator;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.operators.RangeOperator;
import com.xgen.mongot.index.query.scores.Score;
import com.xgen.mongot.util.QueryCancellation;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Groups positive selections within a single required conjunction and document scope. */
final class FacetSelectionGroups {
  private record Arm(Operator operator, boolean scored, Optional<String> dimension) {}

  private final Map<String, FacetDefinition> definitions;

  private final Set<Operator> selectedCompounds =
      Collections.newSetFromMap(new IdentityHashMap<>());
  private final Optional<Map<Operator, Operator>> rewrittenSources;

  FacetSelectionGroups(Map<String, FacetDefinition> definitions, boolean explain) {
    this.definitions = definitions;
    this.rewrittenSources = explain ? Optional.of(new IdentityHashMap<>()) : Optional.empty();
  }

  Map<Operator, Operator> rewrittenSources() {
    return this.rewrittenSources.orElse(Map.of());
  }

  boolean isSelectedCompound(Operator node) {
    return this.selectedCompounds.contains(node);
  }

  private <T extends Operator> T recordSource(T rewritten, Operator original) {
    this.rewrittenSources.ifPresent(sources -> sources.put(rewritten, original));
    return rewritten;
  }

  Operator group(Operator operator) {
    QueryCancellation.check();
    if (operator instanceof EmbeddedDocumentOperator embedded) {
      Operator child = group(embedded.operator());
      return child == embedded.operator()
          ? embedded
          : recordSource(
              new EmbeddedDocumentOperator(embedded.score(), embedded.path(), child), embedded);
    }
    if (!(operator instanceof CompoundOperator compound)
        || !compound.doesNotAffect().orElse(List.of()).isEmpty()) {
      return operator;
    }

    var arms = new ArrayList<Arm>();
    for (var filter : compound.filter().operators()) {
      collect(filter, false, arms);
    }
    for (var must : compound.must().operators()) {
      collect(must, true, arms);
    }
    var groups = new HashMap<String, List<Arm>>();
    for (var arm : arms) {
      arm.dimension.ifPresent(
          path -> groups.computeIfAbsent(path, ignored -> new ArrayList<>()).add(arm));
    }
    // Key by occurrence: two identical authored must clauses can each contribute to the score.
    var replacements = new IdentityHashMap<Arm, Optional<Operator>>();
    for (var values : groups.values()) {
      if (values.size() < 2) {
        continue;
      }
      var anchor = values.stream().filter(Arm::scored).findFirst().orElse(values.getFirst());
      var alternatives = new ArrayList<Operator>();
      for (var arm : values) {
        alternatives.add(
            anchor.scored && !arm.scored
                ? compound(List.of(arm.operator), List.of())
                : arm.operator);
        replacements.put(arm, Optional.empty());
      }
      replacements.put(anchor, Optional.of(compound(List.of(), alternatives)));
    }
    return rewriteRequired(compound, replacements, arms.iterator()).orElseThrow();
  }

  private Optional<CompoundOperator> rewriteRequired(
      CompoundOperator original,
      Map<Arm, Optional<Operator>> replacements,
      Iterator<Arm> occurrences) {
    var filters = rewriteClause(original.filter(), false, replacements, occurrences);
    var must = rewriteClause(original.must(), true, replacements, occurrences);
    if (filters == original.filter() && must == original.must()) {
      return Optional.of(original);
    }
    if (filters.isEmpty()
        && must.isEmpty()
        && original.mustNot().isEmpty()
        && original.should().isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(
        recordSource(
            new CompoundOperator(
                original.score(),
                filters,
                must,
                original.mustNot(),
                original.should(),
                original.minimumShouldMatch(),
                original.doesNotAffect()),
            original));
  }

  private CompoundClause rewriteClause(
      CompoundClause original,
      boolean scored,
      Map<Arm, Optional<Operator>> replacements,
      Iterator<Arm> occurrences) {
    var children = new ArrayList<Operator>();
    @Var boolean changed = false;
    for (var child : original.operators()) {
      QueryCancellation.check();
      Optional<? extends Operator> replacement;
      if (!scored && child instanceof CompoundOperator c && transparent(c)) {
        replacement = rewriteRequired(c, replacements, occurrences);
      } else {
        var occurrence = occurrences.next();
        replacement =
            replacements.containsKey(occurrence)
                ? replacements.get(occurrence)
                : Optional.of(group(child));
      }
      changed |= replacement.isEmpty() || replacement.get() != child;
      replacement.ifPresent(children::add);
    }
    return changed ? new CompoundClause(children) : original;
  }

  private static boolean transparent(CompoundOperator c) {
    return c.score().equals(Score.defaultScore())
        && c.doesNotAffect().orElse(List.of()).isEmpty()
        && c.must().isEmpty()
        && c.mustNot().isEmpty()
        && c.should().isEmpty()
        && c.minimumShouldMatch() == 0;
  }

  private static CompoundOperator compound(List<Operator> filters, List<Operator> alternatives) {
    return new CompoundOperator(
        Score.defaultScore(),
        Optional.of(new CompoundClause(filters)),
        Optional.empty(),
        Optional.empty(),
        Optional.of(new CompoundClause(alternatives)),
        alternatives.isEmpty() ? 0 : 1,
        Optional.empty());
  }

  private void collect(Operator op, boolean scored, List<Arm> arms) {
    QueryCancellation.check();
    if (!scored && op instanceof CompoundOperator c && transparent(c)) {
      c.filter().operators().forEach(child -> collect(child, false, arms));
      return;
    }
    // Names, not paths, identify independent selections. A cross-path exclusion
    // removes this occurrence for that output but does not choose its dimension.
    var matching =
        FacetCollector.excludedFacets(op).orElse(List.of()).stream()
            .distinct()
            .filter(
                name ->
                    this.definitions.containsKey(name)
                        && selectsPath(op, this.definitions.get(name).path()))
            .limit(2)
            .toList();
    if (op instanceof CompoundOperator && !matching.isEmpty()) {
      this.selectedCompounds.add(op);
    }
    // A same-path compound can be removed as a whole for a facet it exempts.
    // A prohibition anywhere inside it still has to hold alongside the positive selections.
    Optional<String> dimension =
        matching.size() == 1 && isPositive(op)
            ? Optional.of(matching.getFirst())
            : Optional.empty();
    arms.add(new Arm(op, scored, dimension));
  }

  private static boolean isPositive(Operator op) {
    return !(op instanceof CompoundOperator c)
        || (c.mustNot().isEmpty() && c.getOperators().allMatch(FacetSelectionGroups::isPositive));
  }

  private static boolean selectsPath(Operator op, String path) {
    return switch (op) {
      case EqualsOperator eq -> eq.path().toString().equals(path);
      case ExistsOperator exists -> exists.path().equals(path);
      case RangeOperator range -> range.paths().stream().allMatch(p -> p.toString().equals(path));
      case InOperator in -> in.paths().stream().allMatch(p -> p.toString().equals(path));
      case CompoundOperator c -> c.getOperators().allMatch(child -> selectsPath(child, path));
      default -> false;
    };
  }
}
