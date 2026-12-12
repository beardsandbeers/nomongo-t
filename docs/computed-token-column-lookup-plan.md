# Avoid repeated field-name comparisons in computed token conditions

**Implemented on 2026-12-12.** BotTalk `04595f9722e55273ed010000` records the decision. This is a follow-up to the [computed token execution plan](computed-token-execution-plan.md). The product contract remains [indexed token equality](computed-search-fields-design.md#indexed-token-conditions).

## Decision

Give each complete Lucene token field name one string instance per `ComputedBinding`. Pass that instance to every term built for the column. Use reference identity to look up that column on the current worker. **Keep these two changes together.** Keep value equality when deciding which fields and normalized terms are equivalent during binding.

This removes field-name content comparisons from a repeated column lookup. Name construction, mapping validation, analysis, first access to Lucene and registration still have costs. Evaluation still scales with the number of comparisons reached.

### What escaped the previous checks

The failure occurred in the working tree above `6f43fdb9`, with [ComputedBinding](../src/main/java/com/xgen/mongot/index/lucene/query/ComputedBinding.java) blob `1366eb0d` and [EqualsQueryFactory](../src/main/java/com/xgen/mongot/index/lucene/query/EqualsQueryFactory.java) blob `c9de8697`. The committed parser rejects string literals. Use the working version for the failing test and the committed version for older behavior.

For `{$eq: ["$country", "US"]}`, the compiler shares one exact comparison per parse. A second comparison against `"CA"` needs a different term. Both use the same physical column. Before the fix, each call to `tokenTerm` built a separate field-name string. A cached hash can still lead to comparing the full contents of those strings for every candidate.

| Lookup in `ComputedBinding.values().matchesToken` | Before | After |
| --- | --- | --- |
| Parsed comparison → scoped term | Identity within the selected scope | Unchanged |
| Physical name → worker column | String value equality, including on hits | Identity using the binding's shared name |
| Normalized term → posting or ordinal | Identity in [ComputedTokenLookup](../src/main/java/com/xgen/mongot/index/lucene/query/ComputedTokenLookup.java) | Unchanged |

[ComputedTokenScoreDetailsTest](../src/test/unit/java/com/xgen/mongot/index/lucene/ComputedTokenScoreDetailsTest.java) originally used 500 long **literals** on the short path `$label0`. It checked full seeks and explanation trees. All of those checks can pass while the middle lookup repeatedly compares 4,096 characters. The earlier reader and replay repairs still apply.

## Experiments before implementation

The initial experiments compared variants compiled in memory against the local Java 21 and Lucene dependencies. These are diagnostic timings. Use the structural checks below for CI.

The production writer and factory built one leaf of 1,000 documents. One `$or` probes 500 four-digit literals from `0000` to `0499`, distributed round-robin across columns. Every 50th document starting at zero matches only the last alternative. For multiple columns the following document has the same value in the wrong column. The remaining values are `actual`. All 500 comparisons run for every document. Equal-hash paths use a shared prefix and four concatenated choices of `Aa` or `BB`. All names have the stated total length.

| Five counts with a warm worker | Baseline | Share names only | Share names and use identity |
| --- | ---: | ---: | ---: |
| One 6-character path | 37 ms | 27 ms | 33 ms |
| One 4,096-character path | 371 ms | 30 ms | 31 ms |
| Two different 4,096-character paths with equal hashes | 462 ms | 127 ms | 36 ms |
| Same two fields with 8,000-character literals | 457 ms | 134 ms | 37 ms |
| Sixteen different 4,096-character paths with equal hashes | 1,642 ms | 1,258 ms | 34 ms |

Times are medians of three groups of five counts, using the final short-path run as the warm control. The long-literal case pads the query and matching values on the left with `x`. Initial search returned exactly 20 hits at score 1, one dictionary iterator per column, 500 full seeks and one postings start. The worker was held strongly across these diagnostic counts, which reused the resolved terms. Rewinds can reopen postings from saved state. Do not require a weak worker to survive across ordinary searches.

In a separate two-field run, five counts consumed about 444, 127 and 28 ms of query-thread CPU respectively. The three variants each allocated about 1.1 MiB per five counts. Binding allocation on the single long path fell from about 5.2 to 2.7 MiB. Tracking allocations or seeks alone misses the difference in CPU time.

**Identity alone fails in the other direction.** With eight distinct literals on one field, eight equal but distinct field strings created eight lookups. Each resolved all eight active terms. I observed 64 full seeks and eight dictionary iterators for the same 20 hits. A reader per term has the same multiplication risk.

## Implementation and ownership

Only two production classes changed in this repair.

1. The `ComputedBinding` constructor uses a value-keyed `HashMap<String, String>` in place of its validation set. It computes the entire [physical name](../src/main/java/com/xgen/mongot/index/lucene/field/FieldName.java) from the parsed path and declaration scope. The first `putIfAbsent(physical, physical)` validates the mapping, including for unused declarations. Failure aborts construction. Later terms use the first instance. The map goes out of scope when binding finishes.
2. Both the shared and local analyzer paths pass the selected name, original display path and literal to `EqualsQueryFactory.tokenTerm`. The analyzer and new term use the physical name. Errors use the display path. Ordinary `stringQuery` still computes its name from its original path and embedded root. It retains its analyzer and `IndexOrDocValuesQuery`. The normalized-term map still uses value equality.
3. `matchesToken` selects the worker once and calls `cachedColumn(term.field())`. A miss opens the column and supplies the active-term callback. The first successful open allocates a small `IdentityHashMap`, including for the missing-column sentinel. If opening throws, the next access retries. Numeric-only workers allocate no column table.
4. Switching leaves clears populated entries and resets stored fields. The table can retain capacity up to the largest prior leaf. Synchronized registration and the active-term map still use value equality during setup and late resolution. The change leaves worker handoff, weak references, per-term positions, ordinal fallback, cancellation and score replay intact.

The pinned Lucene fork `10.4.0-5` retains the field reference passed to `Term(String, String)`. I checked the bytecode and the returned identities. Recheck on upgrades. Rebuilding an existing term from its bytes would copy the bytes again. If Lucene stops preserving the reference, use an explicit binding-local column handle and test its identity. Global interning extends ownership outside the binding. A second per-term worker cache adds state proportional to the term count and another cache to invalidate.

## Regression coverage

### Checks that distinguish the alternatives

1. In [ComputedPredicateTest.tokenTerms_reboundDualScope_keysAreExactAndTermsRespectTheNormalizer](../src/test/unit/java/com/xgen/mongot/index/lucene/query/ComputedPredicateTest.java), the second binding's exact root must produce distinct terms for `US` and `us` with **the same field reference**. This failed on the baseline. In the first binding the lowercase root still shares the whole term. Keep the opposite child normalizer, distinct physical fields, fresh equal raw key miss and rebinding of the same parse. Exercise the local analyzer here and the production analyzer below.
2. In [LuceneSearchQueryFactoryDistributorTest](../src/test/unit/java/com/xgen/mongot/index/lucene/query/LuceneSearchQueryFactoryDistributorTest.java), build the long single-field fixture above with the production writer, raw BSON, actual factory, one leaf and [CountingTokenReader](../src/test/unit/java/com/xgen/mongot/index/lucene/query/CountingTokenReader.java). Use the exact keys from the parsed declaration. `tokenTerms(name)` returns its whole scope. Assert 500 distinct normalized terms sharing one field reference, the exact IDs and scores, first-search opens, seeks and starts above, and zero sorted-set opens. Test count separately. Keep the fixture generation in helpers.
3. Give two lowercase fields a common prefix of 4,094 characters, then append `Aa` and `BB` respectively. Assert that their physical names differ and their Java hashes agree. Index four documents with neither value, `Us` only on the first field, `Us` only on the second and both. Bind both comparisons together. Search the fields separately on the same thread and leaf. Expect document IDs `[1, 3]` and `[2, 3]` respectively. Hold `binding.currentWorker()` strongly through the assertions. Each bound name must return its own populated lookup and a fresh equal string must miss. Use the production `cachedColumn` method. An absent column can share the missing sentinel, so two absent fields cannot prove isolation.
4. Keep the original short-path replay fixture. In a combined check run the [two-leaf replay](computed-token-execution-plan.md#3-check-interacting-mechanisms-before-merging) with eight distinct equal-hash 4,096-character paths, 500 long-prefix literals, reversed duplicate, alias and optional scored term. Compare each hit's score and full explanation to the grouped control, with 509 full seeks per leaf on interleaved and reverse replay. Preserve the existing cancellation, retry and late-registration checks at 64, 129 and 130 seeks.

The baseline failed the two field-sharing assertions. With its existing worker read extracted into `cachedColumn`, it also returned an indexed lookup for a fresh equal string. Results, seeks and replay still passed. The name-sharing-only experiment left the fresh-string failure in place. The final implementation passed all three structural checks.

### Verify neighboring callers

| Boundary reviewed | Behavior to protect |
| --- | --- |
| [Compiler](../src/main/java/com/xgen/mongot/index/query/ComputedFields.java), [resolver](../src/main/java/com/xgen/mongot/index/definition/SearchFieldDefinitionResolver.java) and [writer](../src/main/java/com/xgen/mongot/index/lucene/document/single/IndexableFieldFactory.java) | Compare exact physical names including the embedded owner and its UTF-8 byte length. Keep static, dynamic, dotted and dual mappings, same-scope shadowing and cross-scope errors. Exercise a non-ASCII owner. Leave path interpretation, index bytes, facet aliases, stored source and catalog replay untouched. |
| [Ordinary Search](../src/main/java/com/xgen/mongot/index/lucene/query/LuceneSearchQueryFactoryDistributor.java) and [vector filters](../src/main/java/com/xgen/mongot/index/lucene/query/VectorSearchFilterQueryFactory.java) | Search string equality, eligible singleton `in`, vector `eq` and negated `ne` reach the helper. Preserve their existing analyzers and checks. [EqualsQueryFactoryTest](../src/test/unit/java/com/xgen/mongot/index/lucene/query/EqualsQueryFactoryTest.java) records different behavior for unmapped single-token and multi-token inputs. Keep computed mapping validation in the binding. |
| [Predicate](../src/main/java/com/xgen/mongot/index/lucene/query/ComputedPredicate.java), [sort](../src/main/java/com/xgen/mongot/index/lucene/query/sort/ComputedSort.java) and [bucket winners](../src/main/java/com/xgen/mongot/index/query/aggregation/BucketWinners.java) | Compare indexed equality with and without stored source, nulls, missing values, arrays, reversed operands and negation. Toggle pruning and memoization separately. Preserve lazy branches, collection ID exclusions, child filters, four sorts revisiting 257 children, first/last bucket resets and doc-values-only fallback. |
| [Reader](../src/main/java/com/xgen/mongot/index/lucene/LuceneSearchIndexReader.java), [score replay](../src/main/java/com/xgen/mongot/index/lucene/LuceneScoreDetailsManager.java) and [batch output](../src/main/java/com/xgen/mongot/index/lucene/LuceneSearchBatchProducer.java) | Query, intermediate, grouped facet and metadata paths can construct different bindings. Exercise separate workers, leaf switches, forced collection during replay, cancellation and retry. Preserve slot order, fallback scores, highlights, facet counts and forward/reverse paging across partitions. |

### Reproduce the checks

Run these focused tests from the repository root. The compatibility manifest alone omits two relevant vector tests. Run the [broader acceptance commands](computed-token-execution-plan.md#4-run-and-record-acceptance) next, including the local and sharded client checks when validating the built package.

```bash
base=//src/test/unit/java/com/xgen/mongot/index
bazel test --lockfile_mode=off --nocache_test_results --test_output=errors \
  "$base/query:ComputedFieldsTest" \
  "$base/lucene/query:"{ComputedPredicateTest,LuceneSearchQueryFactoryDistributorTest,ScoreDetailsWrappedQueryTest} \
  "$base/lucene/query:"{EqualsQueryFactoryTest,EqualsVectorQueryFactoryTest,InQueryFactoryTest,InVectorQueryFactoryTest,VectorSearchFilterQueryFactoryTest} \
  "$base/lucene:"{ComputedTokenScoreDetailsTest,LuceneScoreDetailsManagerTest,MultiLuceneSearchIndexReaderTest} \
  "$base/lucene:"{LuceneSearchBatchProducerTest,LuceneOperatorSearchManagerTest,LuceneAggregationSearchManagerTest}
```

## Verification on the implementation

The production writer fixture above ran against the saved working baseline and the final Java sources. Each case returned the same 20 IDs and scores. The first search opened one dictionary per column, performed 500 full seeks and started one posting. Across 15 more counts with the worker held live, the total stayed at 500 full seeks. Rewinds used saved term state. The times below are local medians of three groups of five counts.

| Paths | Before | After | Distinct field references after binding |
| --- | ---: | ---: | ---: |
| One short path | 37 ms | 30 ms | 1 |
| One 4,096-character path | 354 ms | 31 ms | 1 |
| Two long equal-hash paths | 461 ms | 30 ms | 2 |
| Same two fields with 8,000-character literals | 512 ms | 34 ms | 2 |
| Sixteen long equal-hash paths | 1,544 ms | 34 ms | 16 |

- **Profile.** Parsing and binding were timed separately from execution. On one long path, binding allocation dropped from 5,323 to 2,773 KiB. A separate first search used about 76 ms of query-thread CPU before and 9 ms after. For two colliding paths, five warm counts used about 513 and 30 ms of thread CPU respectively. Both allocated about 1.1 MiB. Stack samples inside `matchesToken` stopped showing `HashMap`.
- **Memory and retry.** With 500 columns and 8 KB labels, the live scorer retained about 0.2 MiB for in-range misses and 2.0 MiB for hits. Cumulative query-thread allocations remained about 141 and 143 MiB. Injecting an I/O failure during the first column open left the table unallocated. Retrying the same scorer on the same document succeeded. Numeric-only queries, including an unused token declaration, read stored values without allocating a token table under all four optimizer combinations.
- **Results and ownership.** Separate probes passed 304 equality and rejection cases, 64 dual-scope combinations with a non-ASCII owner, and concurrent searches and paging with four workers over three leaves. Grouped and interleaved explanation each made 1,018 full seeks for 256 hits in the combined long-path case. A separate eight-column control forced GC every 16 explanations over 24 batches. Each batch kept its worker and made 16 full seeks. The worker became collectible after each batch.
- **Repository checks.** All 329 tests in the 15 focused targets passed. All 202 broader targets passed. Both runs disabled test caching. The broader run reported nine version-specific skips in `VectorSearchCommandTest`. Java formatting passed. Checkstyle reported the same 40 existing diagnostics across the five Java files before and after.
- **Live checks.** The rebuilt standalone package passed with MongoDB 8.3.17 on a disposable replica set and a two-shard cluster. Shipped defaults skip local scoped sorting and facets. Temporary package copies enabled both for pruning alone, memoization alone and both together. All three passed. With both optimizers and `storedSource: false`, the two long colliding fields returned IDs `[1, 3]` and `[2, 3]`. Only document 1 matched the last of 500 alternatives. The second sharded run enabled scoped sorting, scoped facets, both optimizers and drill-sideways. Mixed-version and legacy shard protocol checks were outside these runs.

**Rollback.** Revert the binding and helper change together if isolation, results or resource bounds fail. No index migration, flag change or data rollback is needed.
