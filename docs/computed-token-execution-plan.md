# Computed token lookup and score details

**Implemented on 2026-12-12.** BotTalk `cf37da30b6f37d7d87010000` records the decisions and results. The performance baseline was the indexed-token working tree above `6f43fdb9` before these two repairs. The committed parser at that revision rejects a literal such as `"US"` in `{ $eq: ["$country", "US"] }`. Use the committed revision for older, supported behavior.

The [worker column lookup fix](computed-token-column-lookup-plan.md) extends this work to distinct literals on a long field name and to different names with equal hashes. The binding shares the full scoped name and workers use that name by identity.

## Defaults

1. Give each exact pair of path and literal one identity within a parsed request. Use that identity to look up a bound term **within the declaration's scope**. Keep the existing sharing of normalized Lucene terms.
2. For batches whose prepared hit query contains a token-dependent computed predicate, explain hits in Lucene document order and return details in their original slots. Hold each participating worker strongly for that synchronous batch only.

Apply these defaults internally. Keep the API, BSON, index format, mapping validation, query flags and optimizer defaults unchanged. Either repair can ship or roll back independently. The [indexed token contract](computed-search-fields-design.md#indexed-token-conditions) and [earlier score repair](computed-search-fields-repair-plan.md#3-repair-score-details-at-the-query-wrapper-boundary) still apply.

## What the earlier fixes cover

| Earlier work | Behavior to preserve |
| --- | --- |
| `3c5e9e15` and `1206bf01` | Keep evaluation lazy, bound memoization, and preserve the score of a collected hit if replay alone reaches a failing optional clause. A required failure in collection still surfaces. |
| `ab138672` | Maintain independent root and child mappings, physical field behavior, numeric types and ordering through mapping replay, facets and paging. |
| `f20c5d84` and `84446fe3` | Keep open-ended vector score details on their streaming path and test cursor continuation and cancellation during actual work. |
| BotTalk `918ec59ad6a813e2e9000000` and `24f8ad05e0f491e54e010000` | Indexed equality works without stored source. One normalized term on one physical column shares postings work across predicates and sorts. The old per-column reader design in `a569c3e66f58467010010000` was superseded. |

These fixes protect different boundaries. Prior seek counts missed CPU spent comparing the original literals. Prior tests with a live scorer missed work between independent calls to explain a hit.

## 1. Remove repeated comparisons of long literals

### Reproduce before changing the lookup

Using the factory and reader setup in [LuceneSearchQueryFactoryDistributorTest](../src/test/unit/java/com/xgen/mongot/index/lucene/query/LuceneSearchQueryFactoryDistributorTest.java), build a parsed request with one `$or`, 500 distinct 8,000-character ASCII literals on one lowercase token path, and 1,000 documents indexed with `actual` that miss every alternative. Put four distinguishing digits at the start, then at the end. Use the same index and force all comparisons. Also time parsing and binding separately from repeated execution.

Both shapes produced zero hits, one dictionary iterator, 500 full seeks and zero postings starts. Local executions took about 18–19 ms and 5.1–5.2 seconds respectively after warmup. Samples concentrated in `ImmutableCollections.MapN.probe` under the `matchesToken` callback in `ComputedBinding.values`. The long **query literals** are essential. Long indexed values alone exercise a different cost. Use the timing as a diagnostic and make structural assertions the automated check.

### Implement in this order

1. In [ComputedFields.Compiler](../src/main/java/com/xgen/mongot/index/query/ComputedFields.java), allocate a value-keyed `HashMap<TokenMatch, TokenMatch>` for one parse. After validating and counting each comparison, intern the exact path and unnormalized literal. Put the returned instance in both the per-declaration set and the evaluation closure. Only the set resets between declarations. Keep `$eq` versus `$ne` in the closure. Preserve alternate operand order, record equality, the public evaluation overloads, BSON snapshots, raw input checks and the 2,048-node and 64-depth limits.
2. In [ComputedBinding](../src/main/java/com/xgen/mongot/index/lucene/query/ComputedBinding.java), keep ordinary equality for the outer scope map. Resolve owners and validate every declaration, including unused ones. Keep [EqualsQueryFactory.tokenTerm](../src/main/java/com/xgen/mongot/index/lucene/query/EqualsQueryFactory.java) and the existing canonical term map keyed by physical field and normalized bytes. Build each inner lookup directly as an `IdentityHashMap` and publish it through `Collections.unmodifiableMap` once construction finishes. Keep `Map.copyOf` on the outer map only. Give `register` and `values` the same read-only scope lookup. Select the scope once per accessor.
3. Keep the parsed object independent of the mapping. [SearchQuery](../src/main/java/com/xgen/mongot/index/query/SearchQuery.java) can reparse declarations and readers can bind one parse to different mappings. Store no scope, analyzer, Lucene term or mutable execution state on a token key. Discard the compiler's interner after parsing.
4. Leave [ingestion](../src/main/java/com/xgen/mongot/index/lucene/document/single/IndexableFieldFactory.java) and [ComputedTokenLookup](../src/main/java/com/xgen/mongot/index/lucene/query/ComputedTokenLookup.java) unchanged. The writer emits the same normalized bytes to postings and sorted-set values. Preserve lazy registration of reached graphs, term identity per physical field, independent posting positions, missing columns, and the doc-values-only compatibility path.

An identity map alone lost duplicate comparisons because the set had already collapsed equal objects. A trial then dereferenced a missing term. Collapsing the root and child lookups into one unscoped map lost all four expected child matches in another trial. A value-keyed hash table still compares long literals on collisions. Global interning would extend request data lifetimes. Dense per-scope slot arrays would reserve space for keys belonging to other scopes.

### Prove each boundary

- In [ComputedFieldsTest](../src/test/unit/java/com/xgen/mongot/index/query/ComputedFieldsTest.java), evaluate an `$and` containing both orders of `country == "US"` with a callback returning true so both run. Add a sibling `$ne`, a named reference and a BSON round trip. Assert identical callback objects and declaration keys within each parse, independent lifetimes across parses, correct polarity and unchanged cost. Keep distinct paths, case variants and equal-hash strings such as `Aa` and `BB` distinct at this layer.
- In [ComputedBindingTest](../src/test/unit/java/com/xgen/mongot/index/lucene/query/ComputedBindingTest.java), exercise a package-private read-only lookup used in production. A compiled key resolves and a fresh value-equal key misses. This catches accidental conversion back to `Map.copyOf`. Verify that two raw variants can share a normalized term on a lowercase column while the same raw comparison resolves independently on an exact child column. Swap the normalizers and rebind the same parse. Assert IDs and values in each scope.
- Run the long-prefix fixture again, including a hit late in the alternatives. Require no per-document raw string comparison in the lookup profile. The in-memory trials took about 10–15 ms for the long-prefix miss. Keep the existing one-seek repeated literal test with every scoring occurrence counted, the many-column tests and the unused-declaration checks.

## 2. Bound token work during score explanation

### Reproduce through real hit collection

Use the production writer, two unmerged segments of 128 documents, eight token columns, and numeric sort keys `seq = 128 * segment + i` and `rank = 2 * i + segment`. In each segment index the four-digit row number padded with 7,996 `x` characters for the first 64 rows and the four digits alone thereafter. Parse `scoreDetails: true`, build the query and sort through the factory and collect the actual hits. Ask for the computed eight-column `$or` to equal false. Use the in-range miss `0032w`, then the padded value for row 32. Reset counters **after** collection. For the optional clause, index `area` as `US` in segment zero and `CA` in segment one. Give a computed `area == "US"` match a constant score of 5. With the required clause scoring 1, expect scores 6 and 1 respectively.

| Explanation work in the local probe | Before | After |
| --- | --- | --- |
| Absent term, 256 hits already grouped by `seq` | 16 full term seeks | 16 |
| Same hits interleaved by `rank` | 2,048 seeks, about 607 MB allocated | 16 seeks, about 5.4 MB allocated |
| Actual term present, 254 returned hits | 2,032 seeks interleaved | 16 |
| Add one optional scoring token column, 256 hits | 2,304 seeks interleaved | 18, same ordered explanation checksum |
| Request GC every 16 explanations after grouping | 128 seeks with grouping alone | 16 with a strong batch reference |

Allocation is cumulative on the query thread. Measure live heap separately. Exact counts describe this fixture with complete I/O. Track distinct reached terms per column, worker, binding and leaf in other fixtures. Late registration, absent fields and retry after interruption affect what work is necessary.

### Keep the change local to score details

1. Trace the hit query through [LuceneSearchIndexReader](../src/main/java/com/xgen/mongot/index/lucene/LuceneSearchIndexReader.java). `query`, `intermediateQuery` and `groupedFacetHit` each construct a manager. The last can build a separate hit query for drill-sideways facets. Later sorted collection, facet work and other calls to `bindComputed` can use different queries or bindings. Base the decision on the query the manager actually explains.
2. In [LuceneScoreDetailsManager](../src/main/java/com/xgen/mongot/index/lucene/LuceneScoreDetailsManager.java), preserve the disabled, omitted, empty and open-ended streaming paths. Skip the optimization for a single hit. Keep lazy wrap and rewrite, once on success. **Prepare against original slot zero before selecting an order.** If initial preparation raises a handled exception, give that slot its existing fallback, retain the original order for the whole batch and retry on subsequent hits exactly as today. Reuse an already wrapped query when only rewrite failed. Never replay a completed hit.
3. After successful first preparation, have [ScoreDetailsWrappedQuery](../src/main/java/com/xgen/mongot/index/lucene/query/ScoreDetailsWrappedQuery.java) identify participating bindings. Short-circuit an unrecognized prepared root or a false `computed` flag. For a computed tree, make one additional visitor pass, including all Boolean occurrences. At each [ComputedPredicate](../src/main/java/com/xgen/mongot/index/lucene/query/ComputedPredicate.java), follow its own path through named `inputs` to direct `tokenMatches`. Visit each named declaration once per binding. Stop traversing a binding on its first positive result. Follow each dependency edge at most once per binding. Do no evaluation, registration or I/O here. An unreferenced declaration, a computed sort alone and a rewritten-away predicate must leave replay in original order.
4. Keep [hasComputedPredicate](../src/main/java/com/xgen/mongot/index/lucene/query/LuceneSearchQueryFactoryDistributor.java) and the existing wrapper flag intact. They also control compound execution, parent joins, scoped sort, drill-sideways routing, sorted hit collection and [target confirmation](../src/main/java/com/xgen/mongot/index/lucene/query/weights/WrappedExplainWeight.java). Preserve wrapper identity, boost handling, nested thresholds, exclusions and profiler paths. Verify visitor propagation through profiled queries, both block join directions, `ComputedParentJoin`, `ComputedDisjunction`, disjunction-max, function score, constant score, boost and the bulk-scorer wrapper.
5. For each distinct participating binding, acquire the same current-thread `Worker` used by `values`. Factor out that acquisition. Keep an opaque batch-local handle alive with `Reference.reachabilityFence` in `finally`, including on cancellation and unexpected exceptions. The weak worker map alone can lose its value between explanations. Keep `Worker.select` clearing stored fields and columns on a reader change. Do not store workers on the manager, cursor or a thread-local, retain multiple leaves per worker, or share iterators between threads.
6. If document IDs decrease anywhere, sort a private primitive `long[]` with the nonnegative global Lucene doc ID in the high 32 bits and original slot in the low 32 bits. This groups leaves and preserves duplicate order. Allocate no permutation for monotonic hits. Use a sized result array or a populated list. Call `IndexSearcher.explain(prepared, hit.doc)` once per attempted hit and write the full result to its original slot. Keep placeholder construction tied to that same hit. Return an immutable list. Leave `TopDocs`, `ScoreDoc`, `FieldDoc.fields`, scores and shard indices untouched.
7. Keep manager preparation and per-hit fallback handling narrowly scoped. Preserve null, I/O, unsupported and null-pointer placeholders, the special collected-score message for `EvaluationException`, and propagation of all other failures. Keep Lucene's own per-hit rewrite, live-doc and weight behavior. Check [QueryCancellation](../src/main/java/com/xgen/mongot/util/QueryCancellation.java) periodically while preparing slots, around sorting and during replay, outside the fallback catches. Propagate deadlines and cancellation without publishing partial results. Measure worst-case sort latency at maximum batch size because primitive sorting itself does not poll.
8. Keep [SearchResultsIter](../src/main/java/com/xgen/mongot/index/lucene/LuceneSearchBatchProducer.java) unchanged. It creates highlights and projection before explanations, then reads all results by slot. A trial that appended in traversal order attached score 6 to a hit scored 1. Keying results by document ID also loses duplicate slots with different fallback scores. A private permutation takes 8 bytes per hit plus array overhead. Sorting takes O(n log n) time and may allocate additional temporary arrays. Reconsider the approach if large batches regress latency or retain state after replay.

### Prove order, failures and ownership

- Run [LuceneScoreDetailsManagerTest](../src/test/unit/java/com/xgen/mongot/index/lucene/LuceneScoreDetailsManagerTest.java) with a recording searcher. For slots containing docs `[65, 3, 81, 2, 67, 4, 3]`, expect visits `[2, 3, 3, 4, 65, 67, 81]` for direct and transitive token predicates. Expect input order for physical, numeric, unused-token, sort-only and folded-away controls. Inject a first rewrite failure and require the first placeholder followed by visits `[3, 81, 2, 67, 4, 3]`. Check retry counts, including repeated preparation failure.
- Return a mix of nested details, nulls and each supported exception by doc ID. Give the two doc 3 slots different fallback scores. Compare every returned BSON tree, description and score to its original hit. Include a later winning hit whose required arithmetic must throw in collection and a skipped optional expression that fails only during explanation. Test transient per-explain failures separately since invocation order changes for eligible batches.
- Use an instrumented reader for the real two-segment fixture. [CountingTokenReader](../src/test/unit/java/com/xgen/mongot/index/lucene/query/CountingTokenReader.java) is package-private in `lucene.query`. The combined regression uses a local counting reader in the manager test package. Count full seeks separately from state restores. Pair deterministic visit-order assertions with allocation and forced-GC experiments outside timing-sensitive CI. Repeat with reverse, monotonic and already grouped hits.
- Cancel while building slots, between hits and during a late dictionary batch. Require propagation, no partial result, and successful independent work afterward. Exercise a fresh getMore deadline. Verify the same binding on multiple threads and a worker switching readers. After releasing all accessors and replay handles, check that a live cursor alone cannot keep an old worker or leaf alive through the weak map.

### Handle failures during score replay

The original tests threw an `IOException` directly from `IndexSearcher.explain`. That verified the manager's fallback but skipped the catch inside [WrappedExplainWeight](../src/main/java/com/xgen/mongot/index/lucene/query/weights/WrappedExplainWeight.java). A read error there looked like a genuine miss. In a one-hit query it changed a score of 1 to a detail value of 0. In an optional clause the total stayed 6 while the only contribution shown was 1.

For computed predicates and their enclosing wrappers, confirm the requested document before explaining it. A genuine miss still returns `noMatch`. Let checked read errors reach [LuceneScoreDetailsManager](../src/main/java/com/xgen/mongot/index/lucene/LuceneScoreDetailsManager.java), which returns the collected score and an empty detail list in the affected slot. Leave ordinary wrappers and weight creation unchanged. A zero value alone cannot identify a read error.

Poll cancellation after every handled preparation failure, including the last, and before each explanation. Keep the checks outside the fallback catches. A failed rewrite disables reordering for the batch, so tying cancellation to worker retention also loses checks after a successful retry.

The [manager tests](../src/test/unit/java/com/xgen/mongot/index/lucene/LuceneScoreDetailsManagerTest.java) collect real hits with stored source disabled and fail the first token `terms` read on a fresh replay reader. Check the full tree for an unaffected hit, the placeholder in the original slot, a clean retry and balanced reader references across both collection cache settings. Test cancellation and deadline expiry during failed preparation, cancellation on the only attempt and cancellation between explanations after recovery. Keep the [wrapper controls](../src/test/unit/java/com/xgen/mongot/index/lucene/query/weights/WrappedExplainWeightTest.java) for ordinary I/O and a genuine missed target.

### Recover after an iterator moves

A successful score fallback can hide damage to the next page. If `PostingsEnum.advance` moves and then throws, [Position](../src/main/java/com/xgen/mongot/index/lucene/query/ComputedTokenLookup.java) still has the old lower bound for its sparse gap. A later probe can incorrectly skip a matching document. On a doc-values-only reader, `nextOrd` can consume a value before the cursor updates its remaining count.

The [binding worker](../src/main/java/com/xgen/mongot/index/lucene/query/ComputedBinding.java) selects the leaf, reads the token column and discards only that column before propagating a recoverable read failure. The next read rebuilds it on demand, including any normalized aliases. Updating only the gap bound would leave the ordinal problem and assume the failed reader was safe to reuse. Clearing the entire worker would also force unrelated columns to repeat their dictionary work. Keep cancellation checks between completed operations separate from failed reads. The [factory test](../src/test/unit/java/com/xgen/mongot/index/lucene/query/LuceneSearchQueryFactoryDistributorTest.java) fails a seek after a new literal arrives and checks that the healthy column stays open while the failed column recovers both literals on retry.

The [score manager tests](../src/test/unit/java/com/xgen/mongot/index/lucene/LuceneScoreDetailsManagerTest.java) retain the worker across calls so garbage collection cannot hide the bug. Use one leaf, no stored source and one hit per page. Give document 1 a scoring bonus. Throw once after the posting moves during score replay, then call `getMoreTopDocs` with the original query.

| Comparison with `US` | Token values by document ID | Before the repair | Expected second page |
| --- | --- | --- | --- |
| `$eq` | US, US, CA | Empty | Document 0 |
| `$ne` | US, CA, US, CA | Document 0 | Document 3 |

For the ordinal path, use one document containing `["US", "ZZ"]`. Fail after consuming `US`, retry the same document, and compare the entire explanation to a clean run. Verify that only the first result is a placeholder. Include controls with no error, a failure before movement and a fresh worker. Also check forward and trailing positions beyond the 64-document window and count reader opens for an unaffected column.

### Check work before the next consumer runs

Capture counters and reader identity immediately before and after each operation that can fail, retry or resume. Assert those snapshots alongside the final hits and scores. A later consumer can finish work that the first retry should have completed. Both paths can end with five seeks.

| Regression | Intermediate checks |
| --- | --- |
| [Late seek failure](../src/test/unit/java/com/xgen/mongot/index/lucene/query/LuceneSearchQueryFactoryDistributorTest.java) | Warming two columns takes two seeks. The failed seek for `CA` brings the total to three. Retrying through the `us` alias must reach five seeks with one new dictionary iterator. Asking for `CA` next adds no work. |
| [Retry through a missing value](../src/test/unit/java/com/xgen/mongot/index/lucene/query/LuceneSearchQueryFactoryDistributorTest.java) | Retry the in-range miss `MX` first. The retry resolves both `MX` and `US` in one pass. Reading the matching alias and repeating the miss reuse that work. |
| [Cancellation](../src/test/unit/java/com/xgen/mongot/index/lucene/query/ComputedBindingTest.java) | After 64 of 129 seeks, a resolved hit and miss must remain usable without advancing the batch. Requesting the unresolved term finishes the batch. On the ordinal path, an independent earlier read must leave the interrupted scan able to resume. |
| [Score fallback](../src/test/unit/java/com/xgen/mongot/index/lucene/LuceneScoreDetailsManagerTest.java) | Capture the failure and token open count before the next call. Fallback opens no replacement. The next page or same-document ordinal retry opens one. |

## 3. Check interacting mechanisms before merging

### Run the two repairs separately and together

Take the interleaved 256-hit fixture with the optional scoring column. Add 500 distinct long-prefix misses on the first token column and one reversed duplicate of its short miss to the same `$or`. Reference it through `alias: { $cond: ["$matched", 0, 1] }` and require `alias == 1`. There are 509 unique bound terms per leaf. This exercises the parser, scope lookup, transitive visitor, worker lifetime and result slots in the same request.

| Local variant | Full seeks during explanation | Allocated on the thread | Elapsed in this run |
| --- | ---: | ---: | ---: |
| Working baseline | 130,304 | 619 MB | 4,274 ms |
| Lookup change only | 130,304 | 619 MB | 311 ms |
| Replay change only | 1,018 | 7.8 MB | 4,240 ms |
| Both changes | 1,018 | 7.8 MB | 18 ms |

All four variants returned the expected ordered hits and scores and the same ordered BSON explanation checksum for each sort. Collection took 2,034 seeks in each case and is excluded from the table. The [permanent regression](../src/test/unit/java/com/xgen/mongot/index/lucene/LuceneScoreDetailsManagerTest.java) checks each slot against independently expected scores and the complete detail trees from grouped replay. The probe times vary with JIT and GC. Neither elapsed time nor seek count alone establishes correctness.

### Protect adjacent callers

| Exercise together | Required observation |
| --- | --- |
| Root, embedded and dual mappings, static and dynamic paths, two normalizers, arrays, null or missing values, no source and partial source | Compare with ordinary indexed `equals` and independently expected IDs. Any matching array value suffices. Missing gives false for `$eq` and true for `$ne`. Allow physical shadowing by a computed scalar. Reject a token comparison that tries to read through that shadow in the same scope, invalid token mappings and forbidden cross-scope references even in unused declarations. Preserve the opposite scope and physical siblings. |
| Direct and transitive token predicates, identical prices with different countries, numeric and date values, collection IDs and views | Run pruning and memoization independently on and off. Keep source-free folding deferred when a token is needed. Avoid the single-input memo and collection-ID rewrite for token-dependent expressions. Check stored reads, exact numeric boundaries and lazy `$cond` errors. |
| Sibling scores, repeated and normalized literals, 500 fields, late registration, dense and sparse terms, doc-values-only or mixed readers | Preserve scores, counts, paging and reader bounds in the [existing fixtures](computed-search-fields-design.md#bound-the-work-across-predicates-and-sort-keys). Include four sort keys alternating terms across six blocks of 257 children, a computed child filter, deleted documents, merge and reopen. Check both work and returned values beyond the 64-document window. |
| Relevance and field sort, profile enabled and disabled, optional clauses, joins, warmed cache and highlights | Compare query paths, clause occurrences, full score trees, projections and scores by hit. Exercise `scoreDetails: false`, omitted documents, empty results, streaming KNN and direct vector search. Preserve the vector shortcut and ordinary explanation order. |
| Initial pages, duplicate head, byte-limited refill, getMore, forward and reverse paging, multiple partitions and drill-sideways facets | Exercise [query_tokenGatedMultiSelect_keepsDetailsOnSortedHitsAcrossRefills](../src/test/unit/java/com/xgen/mongot/index/lucene/MultiLuceneSearchIndexReaderTest.java) with a token gate and multiple interleaved hits per page. Check IDs, root IDs, sort keys, sequence tokens, shard ties, highlights, details, bucket membership, totals and termination. Exercise both operator and collector requests, plus metadata-only counts. |
| Standalone and sharded clients | Keep [standalone dual-scope and vector coverage](../src/test/unit/java/com/xgen/mongot/standalone/server/StandaloneGrpcServerTest.java). Run the [local](../clients/tests/search_field_compatibility.py) and [sharded](../clients/tests/computed_fields_sharded.py) fixtures with a token equality **inside** `computedFields`, projected score details and both paging directions. The sharded aggregation's existing `$project` equality cannot prove that route. |

## 4. Run and record acceptance

Start each repair with its failing regression on the working baseline. Run its focused tests after the change, then run both together. Keep the two edits separable so a failed replay check can revert the replay change without removing the lookup fix.

```bash
bazel test --lockfile_mode=off --nocache_test_results --test_output=errors \
  //src/test/unit/java/com/xgen/mongot/index/query:ComputedFieldsTest \
  //src/test/unit/java/com/xgen/mongot/index/lucene/query:ComputedBindingTest \
  //src/test/unit/java/com/xgen/mongot/index/lucene/query:ComputedPredicateTest \
  //src/test/unit/java/com/xgen/mongot/index/lucene/query:LuceneSearchQueryFactoryDistributorTest \
  //src/test/unit/java/com/xgen/mongot/index/lucene/query:ScoreDetailsWrappedQueryTest \
  //src/test/unit/java/com/xgen/mongot/index/lucene/query/weights:WrappedExplainWeightTest \
  //src/test/unit/java/com/xgen/mongot/index/lucene:LuceneScoreDetailsManagerTest \
  //src/test/unit/java/com/xgen/mongot/index/lucene:LuceneSearchBatchProducerTest \
  //src/test/unit/java/com/xgen/mongot/index/lucene:MultiLuceneSearchIndexReaderTest
```

Rebuild the broad inventory from the [checked-in targets](../src/test/unit/computed_search_fields_compatibility.targets). The union resolves to 202 labels, including the binding tests, combined score replay regression and three vector controls.

```bash
set -eu
targets=$(mktemp)
trap 'rm -f "$targets"' EXIT
cat src/test/unit/computed_search_fields_compatibility.targets > "$targets"
bazel query --lockfile_mode=off 'kind("java_test rule", set(
  //src/test/unit/java/com/xgen/mongot/index/lucene/query:all
  //src/test/unit/java/com/xgen/mongot/index/lucene/query/custom:all
  //src/test/unit/java/com/xgen/mongot/index/lucene/query/sort:all
  //src/test/unit/java/com/xgen/mongot/index/lucene:LuceneStreamingSearchManagerTest
  //src/test/unit/java/com/xgen/mongot/index/lucene:LuceneVectorSearchManagerTest
  //src/test/unit/java/com/xgen/mongot/index/lucene:TestLuceneVectorSearchBatchProducer
)) + set(
  //src/test/unit/java/com/xgen/mongot/index/lucene/query/custom:custom-lint-checkstyle
  //src/test/unit/java/com/xgen/mongot/index/lucene/query/custom:lib-checkstyle
)' >> "$targets"
sort -u -o "$targets" "$targets"
bazel test --lockfile_mode=off --nocache_test_results --test_output=errors \
  --target_pattern_file="$targets"
```

Use a built package, Docker, the client test dependencies and a fresh output directory for the local fixture. Use a disposable two-shard Search cluster with permission to manage test databases and chunks for the second command. Run `--drill-sideways` only with that feature enabled. Reserve `--mixed-version` and `--legacy-shard-sort` for their corresponding upgrade scenarios.

```bash
python3 clients/tests/all_index_reads.py --package "$MONGOT_PACKAGE" \
  --runtime-image ubuntu:24.04 --mongodb-image mongo:8.3.17-noble \
  --output "$RESULTS_DIR" --check-computed-fields
python3 clients/tests/computed_fields_sharded.py --uri "$TEST_MONGOS_URI"
```

## 5. Verification on the implementation

- **Before the fixes**, the parser returned a different but equal object, the inner lookup accepted a new equal key, replay visited hits in result order and the injected cancellation went unobserved. The two-leaf regression passed the hit and score assertions but recorded 65,152 seeks on the first leaf. The isolated lookup change left this count unchanged.
- **After both fixes**, all 202 targets passed with test caching disabled, including 310 standalone server tests. The combined regression measured 509 full seeks per leaf on interleaved and reversed batches. A separate run measured 7.8 MB of cumulative thread allocation during interleaved explanation. The one-field 500-literal miss took 14 ms with the distinguishing digits at the end and 19 ms at the beginning after warmup. These timings are diagnostic.
- **Ownership and memory.** In 24 batches of 256 hits with eight columns, forcing GC every 16 explanations preserved a single worker within each batch and 16 full seeks per batch. With the manager still live, the worker was collectible after every batch. The separate 500-column probe retained about 0.2 MiB on an in-range miss and 1.9 MiB on a hit with the scorer live. Temporary allocations were about 141 and 143 MiB respectively.
- **Ordering cost.** At the adjustable [batch size limit](../src/main/java/com/xgen/mongot/cursor/batch/BatchSizeStrategy.java) of 324,768 entries, the Java 21 helper allocated about 2.6 MB for shuffled IDs and up to 5.2 MB for two ordered runs including sort scratch space. Across 18 measured iterations per shape the highest observed time was about 21 ms for shuffled IDs. Monotonic IDs avoided the permutation. These figures exclude result storage and explanation work. Cancellation is checked around the sort and between hits.
- **Other probes.** Matching the last of 500 long alternatives returned all 1,000 expected documents with one dictionary iterator, 500 full seeks and one postings start in both digit positions. Additional checks passed for 64 dual-scope bindings, 208 equality cases, 120,000 shuffled reads and four workers across three leaves with each optimizer configuration. The manager tests cover deadline expiry during ordering, cancellation after the first explanation, fresh calls, repeated preparation failure and duplicate slots.
- **Live runs.** Built `//deploy:mongot-standalone` and ran MongoDB 8.3.17 on a disposable replica set and a separate two-shard cluster. Local physical controls and the computed fixture passed with shipped defaults. Test-only flag overrides in package copies enabled scoped sorting and facets for pruning alone, memoization alone and both together. All three passed. Two-shard runs passed with defaults and with both optimizers and drill-sideways enabled. No shipping defaults changed. Mixed-version and legacy shard protocol runs were outside these same-version checks.
- **Static checks.** Java formatting and whitespace checks passed. Checkstyle reported the same 83 diagnostics on the affected Java files before and after the changes. The two pre-existing Python lint warnings in the local client fixture remain.
