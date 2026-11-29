# BSON path identity in Search indexes

**Design and impact analysis for [PR 11](https://github.com/beardsandbeers/nomongo-t/pull/11).** The historical review used `c22e261a` against `ac9adee4`. The [implementation impact table](#impact-analysis-for-the-current-fixes) pairs each correction with behavior that must keep working.

A query for `a.b` can reach the literal key `{"a.b":42.75}` and the nested key `{"a":{"b":42}}`. A
number mapping can encode both values as the Lucene integer `42`. A facet may deliberately count both.
An integer equality join must exclude the fractional value. Once the writer has discarded the
distinction, a more elaborate query lookup cannot recover it.

**Keep exact BSON segments through ingestion. Resolve the public dotted path to all reachable
declarations within its scope. Let each operation choose the physical fields whose contents satisfy its
contract.** The writer, reader and exporter should use the same generation-specific description of those
fields. Extend the existing definition resolver, Lucene field naming and query factories. The proposed
storage changes are confined to cases where existing fields cannot supply the required evidence.

The proposal changes what a generation writes for ambiguous joins and text, what a static export
carries for a sparsely populated numeric path, and which numeric ordering a query promises. It also
changes when replication may discard an update. That last decision happens before Lucene sees the
document and can be fixed independently of the on-disk format.

The recurring failure is that two stages answer the same question independently with different
information. The writer sees BSON key boundaries, a query factory sees declarations, and a partition
merger sees only BSON result keys. An answer that is valid at one stage can be wrong at the next. Each
implementation step below names the producer, the consumers that must share its decision, and a
public result with a known expected value.

## What the fixes and reviews established

There are 20 commits and 109 changed files in the reviewed diff. The GitHub PR has no posted review or
comment threads. The chronology below comes from the patches, the tests added or removed at each
revision, and the previous review reproductions. The early fixes followed a vector through a failed
first write or restart. The later ones followed scalar, text and vector mappings through export and replay.
[Branch diff](https://github.com/beardsandbeers/nomongo-t/compare/ac9adee4eb6e83be3e45a4192e9ead0ba07fc837...c22e261a0a2d3cc04d18b4252af18608fc2e32ff)

| Commit | What actually changed and what later work depends on |
| --- | --- |
| `901a4cf0` | Added BSON vectors to Search type sets, shared dimension binding and publication after a successful write. Included competing first-write and partial-commit tests from the outset. |
| `fc4a793d` | Pre-analyzed and replayed token streams for first writes so analyzer rejection cannot first register the wrong Lucene vector field. Recovered legacy fields across partitions. The spelling hints in commit data were temporary. |
| `65524bee` | Added regression tests for a binding learned after planning, rejected fixed vectors and mapping replay. No production fix in this commit. |
| `2089af47` | Made execution use the vector field selected by planning and recognize a bare empty query. |
| `f2b56103` | Validated a BSON vector candidate's dimensions before claiming a shared field name. |
| `1aa60cc6` | Recorded V1 exact typed paths on live documents and added field-based checks for legacy segments. |
| `953ca16b` | Unwrapped vector and constant-score queries so count and explain also honor the empty plan. |
| `44c490c0` | Added V2 indexed observation terms, a coverage marker, oversized-entry fallback and a temporary reader cache for older observations. |
| `0e6b7dce` | Distinguished scalar and vector observations across embedded shapes and tightened legacy export checks. |
| `95f4a1ee` | Shared effective analyzer selection with the exporter and preserved embedded autocomplete after replay. |
| `fbe345ec` | Added V3 presence and typed evidence. Removed both legacy reader caches and checked coverage directly. |
| `6ab20cdd` | Removed obsolete spelling and unknown-path hints from new commit data. Kept the dimension checkpoint. |
| `fa8b0544` | Resolved vector and geo declarations reachable through alternative splits, including a literal under a closed prefix. |
| `fa7d8aed` | Combined string multi definitions and persisted the choice of type-set similarity by generation. Existing and newly rebuilt indexes can score differently. |
| `1ffb2ec5` | Checked live legacy postings in blocks of 4,096 documents, excluding deletes and documents covered by V3. |
| `b5ba21e8` | Distinguished the valid empty BSON key in the observation encoding and recovered its type from earlier evidence. |
| `5c321d23` | Formatted a schema test fixture. |
| `4e045eb1` | Introduced generation-specific scoped analyzer resolution and typed query fallback. Native update filtering still normalizes the change path before calling the resolver. |
| `1c049f07` | Reconciled explicit and dynamic vector aliases, repaired presence and legacy export defaults, preserved mapping version through auto-embedding derivation, and guarded static BSON-only vectors in catalog v5. |
| `c22e261a` | Addressed the five preceding findings across vector order, bucket assignment, highlight lookup, metric inputs and empty-key statistics. Numeric precision selection now also treats ordinary nested paths as mixed. |

Two gaps explain how a green run and a wrong answer coexisted. The multi-highlight fixture gave **both**
spellings the requested multi and checked that a highlight existed and survived replay. An ineligible
sibling and an assertion on the exact marked text were both missing. The numeric fix used
`path.isNested()` to preserve mixed-column precision after replay. A static, unaliased nested field
satisfies that test too. The first review of `c22e261a` reproduced six failures after the preceding
fixes had passed 34 targeted suites. Five nearby controls still passed. MongoDB 8.3.17 reproduced the
false join and wrong highlight through its own aggregation pipeline. The scalar-only exporter already
split physical names into nested components on the PR base.
Its loss of literal keys predates the latest fixes.
[Highlight fixture](../src/test/unit/java/com/xgen/mongot/standalone/server/StandaloneGrpcServerTest.java)
· [Boundary selection](../src/main/java/com/xgen/mongot/index/lucene/LuceneFacetContext.java) ·
[Base exporter](https://github.com/beardsandbeers/nomongo-t/blob/ac9adee4eb6e83be3e45a4192e9ead0ba07fc837/src/main/java/com/xgen/mongot/index/lucene/LuceneIndexMappingExporter.java#L83)

The next doublecheck reran those six cases, added four, and ran six nearby controls against
`c22e261a`. Ten focused JUnit cases exposed incorrect results and all six controls passed. A packaged
standalone process independently reproduced the score, sort and minimum results. Native MongoDB
8.3.17 reproduced the skipped update. The stream filter, mixed-sort comparison and single-column
function reader already existed on the PR base. The branch extends the mappings and consumers that
rely on them. Fixing only the latest diff would leave those paths intact.

| Newly verified at the reviewed head | Result at the boundary that matters to the caller |
| --- | --- |
| Replicated update to the literal key `a.0.b` | MongoDB stored `aftertoken`. After a later insert was searchable, native Search still found only `beforetoken` for the updated document. A full replacement made only `aftertoken` searchable. |
| Function score on literal int64, nested double, missing, array | In ID order the scores were `[1,9,1,1]` on the source and `[7,1,1,1]` after export and replay. The expected scores are `[7,9,1,1]` on each. |
| Ascending sort of int64 9007199254740993 (ID 1) and double 9007199254740992 (ID 2) | Search returned `[1,2]` and the secondary key broke a false tie. Descending with the secondary direction reversed returned `[2,1]`. The returned BSON sort keys retained both original values. |
| Numeric facet minimum and maximum over the same documents | Both returned int64 9007199254740993 when the two documents were collected in one partition. The smaller value is the BSON double. |

## Current path from index creation to query and export

| Stage | Path through the reviewed code | Responsibility in the design |
| --- | --- | --- |
| Create, open, update | The standalone catalog validates the public definition. Native index management uses `IndexMapper`. A Search generation carries its definition and analysis version. `InitializedLuceneSearchIndex` gives its readers and partition writers a resolver and shares vector dimensions across them. | Compile the effective mapping at this boundary for either owner. Keep the physical layout and the analysis/scoring version durable. A live schema revision creates an immutable successor view. |
| Ingestion | gRPC `Documents.upsert` enters `ApiIngestionManager`. MongoDB initial sync and change-stream indexing use the replication writer path. Both reach `IndexWriter.updateIndex`. `BsonDocumentProcessor` visits actual BSON keys and array boundaries. `LuceneDocumentHandler` checks the literal child declaration before using its dynamic mapping. Embedded handlers create Lucene child blocks. | Retain exact segments, actual embedded-root segments, BSON type, value order and array context until the value has been assigned to its physical fields. Keep ownership, admission, replication checkpoints and write concerns at their existing layers. |
| Write, refresh, commit | `IndexableFieldFactory` builds fields. `TypeSetVectorWriter` selects candidates. `MappingObservations.finish` sees the block before Lucene's atomic document update. The gRPC batch checks limits after each update, then refreshes or commits according to write concern. | Rejection before the atomic update preserves the old document. A cancellation, post-write limit, refresh or commit failure can leave an applied prefix. Keep block acceptance, search visibility, durable dimensions and client acknowledgment distinct. Test retries by ID and inspect the visible and committed states. |
| Query and continuation | Native `SearchCommand` and gRPC `StandaloneQueryService` create cursors. `CursorFactory` calls the pinned snapshot or the index reader. Lucene builds the operator or collector, performs initial search and returns batch producers. Multi-partition readers merge hits and metadata. `getMore` continues the cursor. | Resolve operation inputs against the associated schema and reader capabilities. Carry selected fields through execution, count, explain, paging and partition reduction. Join planning pins both indexes. An empty leaf contributes zero hits or values. |
| Export and statistics | `StandaloneRuntime.getIndexMappings` leases a generation and refreshes its reader. It selects snapshot observations or a field-info export. Statistics acquire their own snapshots and attribute Lucene storage to logical paths. | Export a static mapping from configured declarations and attributable live evidence across the pinned partition readers. Keep storage accounting, durable bindings and export presence independent. |

[Native mapping](../src/main/java/com/xgen/mongot/server/command/management/util/IndexMapper.java) ·
[Standalone writes](../src/main/java/com/xgen/mongot/standalone/ingestion/ApiIngestionManager.java) ·
[Replicated writes](../src/main/java/com/xgen/mongot/replication/mongodb/common/DefaultDocumentIndexer.java)
· [Generation wiring](../src/main/java/com/xgen/mongot/index/lucene/InitializedLuceneSearchIndex.java) ·
[Block writer](../src/main/java/com/xgen/mongot/index/lucene/writer/SingleLuceneIndexWriter.java) ·
[Export entry point](../src/main/java/com/xgen/mongot/standalone/runtime/StandaloneRuntime.java)
· [Native search](../src/main/java/com/xgen/mongot/server/command/search/SearchCommand.java)
· [Standalone search](../src/main/java/com/xgen/mongot/standalone/server/StandaloneQueryService.java)
· [Shared cursor dispatch](../src/main/java/com/xgen/mongot/cursor/CursorFactory.java)

### Replicated updates before the shared writer

`ChangeStreams.updateDescriptionAppliesToIndex` parses updated fields, removed fields and truncated
arrays as dotted paths. Its numeric-component filter reduces `a.0.b` to `a`. On a closed root with a
literal declaration for `a.0.b`, the resolver never sees that declaration. The native fixture changed
that key with `$setField` and left a 1,500-byte padding field untouched. An independent expanded
stream observed `operationType: "update"`, the new value in `updatedFields`, and
`disambiguatedPaths: {"a.0.b":["a.0.b"]}`. The fixture waited for a subsequent insert to be
searchable on the same single-partition index before reading both tokens. Regular scan and stream
projections already request the whole parent for a literal
dotted, empty or dollar-prefixed key, or the whole document at the root. The change-stream projection
also preserves the entire update description. Preserve those properties through both command builders.

Use the driver's disambiguated components when supplied. String components remain BSON keys, including
numeric strings, and numeric components designate array indexes. Include changes to ancestors or
descendants of indexed, dynamically reachable, embedded, stored-source and auto-embedding inputs.
When disambiguation is absent, consider the raw dotted name and plausible array ancestors. Skip only
when every interpretation is provably irrelevant. An ambiguous or unusable description takes the
normal full-update path. Views retain their existing unconditional admission. Apply the same decision
to bufferless initial-sync catch-up and steady state, including batches already filtered or coalesced
to a full update. A later checkpoint can already cover a skipped write. Correct existing stale
replicated data by rescanning the affected source through native generation rebuild and catch-up.
Changing the predicate alone repairs only future events.
[Change-stream filtering](../src/main/java/com/xgen/mongot/replication/mongodb/common/ChangeStreams.java)
· [Initial-sync filter](../src/main/java/com/xgen/mongot/replication/mongodb/initialsync/BufferlessChangeStreamApplier.java)
· [Steady-state event handling](../src/main/java/com/xgen/mongot/replication/mongodb/common/ChangeStreamDocumentUtils.java)
· [Source projections](../src/main/java/com/xgen/mongot/replication/mongodb/common/Projection.java)

## Mapping resolution and physical identity

1. **Write lookup takes an exact path.** Use the mapping tree and immutable lists of BSON key segments
   when identity matters. `["a.b"]`, `["a","b"]` and `["","child"]` are distinct. Represent document
   root separately from the valid key `""`. Keep ordinary document traversal, embedded block identity, a
   named multi-field and a public query path as distinct inputs. `FieldPath.equals` compares dotted
   text, so it is suitable for a logical query key and unsafe as the key for exact observations.
2. **Query lookup takes a dotted name and scope.** Add an enumeration operation to
   `SearchFieldDefinitionResolver` that returns all reachable contributors with their effective options.
   Follow actual static children and dynamic defaults, including named type sets, ordinary document
   descendants and all matching embedded declarations. A closed or scalar ancestor closes that
   traversal. It may still have a legal literal sibling. Preserve the established precedence for
   choosing the effective analyzer, similarity and vector specification of an existing physical field.
3. **Bound the enumeration.** Compile the finite static children and reachable dynamic defaults once per
   revision. At lookup, walk matches in the finite declaration tree. Memoize by declaration, offset in
   the dotted path and embedded scope during one resolution. Represent the repeated implicit
   dynamic-document case once per applicable rule. Deduplicate equivalent contributors by semantics.
   Avoid enumerating every possible split of a long dotted string. Cache reusable results only within a
   bounded generation/revision lifetime. Ingestion already knows its exact path and needs one traversal.
4. **Make callers state what they need.** An existence check can stop at its first eligible contributor.
   MLT needs a union of searchable multis. An integer join needs proof about *every writer* to the
   chosen column. A highlighter needs the stored text corresponding to the specific matched postings.
   Provide typed results from existing query and aggregation contexts. Keep the current convenience
   lookup only for callers that genuinely accept one answer.
5. **Name physical fields deterministically.** Keep existing names for ordinary, compatible mappings.
   For a required variant, extend `FieldName` with a reserved, versioned encoding of scope, logical
   target (including multi name) and effective layout. Use an unambiguous encoding for empty components,
   dots and delimiters. Derive the discriminator from stable semantics shared by dynamic and exported
   static declarations. Declaration ordering, runtime object identity, hash collisions and which
   partition writes first must never choose the on-disk name. Readers distinguish schema-permitted
   fields from fields present in this leaf. For two embedded roots with the same public name, keep their
   exact root identities through child selection. A child predicate and its sort/facet value must come
   from the same matching child block before reduction to a root document.

These are extensions to the existing typed mapping and field-name mechanisms. A process-wide alias
registry would lose generation ownership. Changing `FieldPath.equals` globally would also change
existing query maps, vector binding keys and public path comparisons.
[Field paths](../src/main/java/com/xgen/mongot/util/FieldPath.java) ·
[Resolver](../src/main/java/com/xgen/mongot/index/definition/SearchFieldDefinitionResolver.java) ·
[Hierarchy](../src/main/java/com/xgen/mongot/index/definition/FieldHierarchyContext.java) ·
[Lucene field names](../src/main/java/com/xgen/mongot/index/lucene/field/FieldName.java)

Before enabling a new field prefix, verify every consumer of its encoded name. `LuceneCodec`
strips a prefix and looks up per-field vector configuration. A changed decode can select a default
codec instead of the configured one. `LucenePath` enumerates physical fields for wildcard queries
and filters known internal prefixes. Decode public variants to their logical targets once and keep
private join and highlight fields out of enumeration, `exists`, MLT, sort eligibility and export.
Check query analyzers and dynamic-prefix lookup, synonym/automaton construction, unified-highlighter
field matching, field-info sort inference, index-sort optimization, explain and metric attribution.
Test the public field list and actual query results on the same fresh and merged readers.
[Codec dispatch](../src/main/java/com/xgen/mongot/index/lucene/codec/LuceneCodec.java) ·
[Wildcard discovery](../src/main/java/com/xgen/mongot/index/lucene/query/util/LucenePath.java) ·
[Sort field inference](../src/main/java/com/xgen/mongot/index/lucene/searcher/FieldToSortableTypesMapping.java)

## Writer and reader contracts

### Vector discovery

Retain the branch's single-valued BSON subtype 9 rule at the root and in ordinary documents. Preserve
the existing static vector input path for numeric arrays, the exported `bsonVectorOnly` restriction, and
the separate vector-search index and embedded-vector contracts. Validate the binary header, supported
encoding, padding, dimension range, similarity and quantization before a candidate can claim a field.
Require 1–8192 dimensions and a multiple of eight for binary quantization. Preserve the type-specific
rules for float, byte and packed-bit inputs, zero cosine vectors, and float16 on Lucene. Keep legacy
Search vector/knnVector and vector-search index decoding and flag checks on their existing paths.

Multiple dynamic spellings sharing a public vector field use one effective rule and dimension contract
for that generation. Use the applicable explicit Search vector specification first and the resolved
type-set rule otherwise. Preserve the resolved precedence of older generations. Freeze that effective
specification for every participating spelling and materialize it in the static export. Reject a new
schema at admission if it asks a single public vector plan to serve incompatible fixed dimensions or
encodings and the existing precedence rules do not settle the conflict. Include both source declarations
in the diagnostic. The writer and query factory must select the same encoding.

Within a document, rejection belongs to the exact spelling. The first valid vector of the accepted
length owns the shared physical field in BSON traversal order. During first discovery retain valid
candidates by length until the writer decides. Under the existing generation/partition locking, publish
a new binding only after Lucene accepts the block. Commit each participating partition's decisions,
including a known dimension used to skip a mismatch, together with its ordinary commit data. Restore all
partitions and reconcile bindings before serving the generation. An inconsistent committed dimension is
a recovery error. Deleting the last hit removes a live spelling while retaining the generation's
dimension.

Keep recovery's two inputs distinct. `MultiLuceneIndexWriter.commit` commits in reverse partition
order so partition zero's user data is the conservative replication checkpoint. Recover vector
dimensions from every partition that may already have committed. A crash between those commits can
legitimately result in replay of an event whose dimension was already recorded on another partition.

Have exact search, ANN, rescoring, filters, count and explain consume the field, dimension, encoding and
empty-plan decision produced by the vector factory. Preserve input validation for an unbound path. A
sparse partition contributes an empty result for a valid plan. Independently built shards may learn
different dimensions.
[Vector writer](../src/main/java/com/xgen/mongot/index/lucene/writer/TypeSetVectorWriter.java) ·
[Vector planning](../src/main/java/com/xgen/mongot/index/lucene/query/VectorSearchQueryFactory.java) ·
[Manager selection](../src/main/java/com/xgen/mongot/index/lucene/LuceneSearchManagerFactory.java)

### Integer equality joins

A joinable number is an original BSON int32 or int64 indexed through an integer-only declaration
(`representation:int64`, `indexIntegers:true`, `indexDoubles:false`). Ordinary numeric filters and
facets retain their existing storage conversions. If all contributors to a physical integer column are
joinable, reuse its long points and sorted numeric DocValues. If that column also admits doubles, write
a dedicated integer join field **only for eligible occurrences**, with both long points and sorted
numeric DocValues. The ordinary numeric columns remain available for range queries and metrics. A
distinct double column beside a provably clean integer column needs no extra field.

Keep equality-domain identity (type and token normalizer) separate from where the values are stored.
Today the multi-partition snapshot delegates `joinFields` to its first child. `JoinPlanner` picks the
first foreign field of the same type, compares the entire `JoinField` for equality and passes the
local field to membership preparation. Foreign collection then forwards only path and type, and the
foreign reader reconstructs a column. Local materialization reconstructs another. Adding a physical
name to the record's equality would reject a clean foreign column paired with a dedicated local one.

Resolve local and foreign bindings on every pinned partition, including through the reader wrappers.
Have collection consume the selected foreign binding and give materialization the local binding for
both point-set and DocValues execution. A safe empty partition supplies no keys. An unprovable legacy
column cannot participate in that domain. Preserve the operator's validation for incompatible
normalizers and its disjunction across compatible domains under `filter` and `mustNot`. Retain the
membership budget, work limits, self-join snapshot reuse and reader leases.

| Source document | Ordinary integer column | Dedicated join field | Evidence used by export |
| --- | --- | --- | --- |
| ID 1 with `{"a.b":42.75}` under a declaration indexing doubles as int64 | `42` | Absent | Segments `["a.b"]`, number with the source declaration's options |
| ID 2 with `{"a":{"b":42}}` under an integer-only declaration | `42` | `42` | Segments `["a","b"]`, integer-only number |

A foreign key of `42` materializes a long membership set. The local point or DocValues query reads the
dedicated field, so the only hit is **ID 2**. Export re-emits the two write declarations. Reindexing the
same BSON must produce ID 2 again. Swap the roles of the indexes and repeat. Also test both values on
the same document, an integer above 2^53 and a partition with no eligible keys.
[Planner](../src/main/java/com/xgen/mongot/extensions/join/JoinPlanner.java) ·
[Partition snapshot](../src/main/java/com/xgen/mongot/index/lucene/MultiLuceneSearchIndexReader.java) ·
[Foreign reader](../src/main/java/com/xgen/mongot/index/lucene/LuceneSearchIndexReader.java) ·
[Local membership](../src/main/java/com/xgen/mongot/index/lucene/query/JoinQueryFactory.java) ·
[Numeric execution strategies](../src/main/java/com/xgen/mongot/index/lucene/query/custom/NumericJoinQuery.java)

### String indexing, scoring and highlighting

Lucene requires a consistent postings layout and norms setting for each physical field. New-format
writers should give incompatible effective `indexOptions` or `norms` distinct physical variants. Compile
this decision for base and multi-fields before accepting writes. This preserves both legal BSON shapes,
including documents where they coexist. Rejecting every schema with a *possible* dynamic dotted
collision would also reject conventional indexes that work today. Validating only the first observed
spelling leaves the second write order-dependent.

Keep the existing analyzer and similarity rules for compatible shared fields, including named type-set
defaults, inherited dynamic prefixes and generation-specific winners. A change to `store` alone should
preserve the scored postings and their collection statistics. For split fields, compile text predicates
per variant with its actual capabilities and analyzer. Treat equivalent clauses across variants as
alternatives under the same logical clause, take the best score across those alternatives, and count a
matching document once. Preserve ordinary scoring on a shared field. Define phrase/span matching within
a coherent position stream. Explain should identify the effective public target and contributing
variants. Apply the same expansion to query-string, wildcard, regex, synonyms and autocomplete where the
operator supports the relevant field type. A query that requires positions selects position-capable
variants under its existing validation rules. For `matchCriteria:all`, keep each required term or
analyzed clause required even when different variants supply different terms. A phrase or a multi-token
synonym that depends on positions must match a coherent token stream within one capable field. Test
both shapes of query on one document with values in both fields. Validate against the same variant
list consumed by execution. Preserve the base revision's rejection for a path with no capable variant.

For highlights, the stored value and the indexed occurrence need a provable correspondence. Reuse base
stored text for a multi only when its **ordered value sequence** is identical for that target. Otherwise
record the eligible text under the requested target and its occurrence boundaries. Carry the exact
embedded scope, multi, source value ordinal and start/end offsets in the indexed stream. Obtain
boundaries from the actual analyzer's corrected offsets and inter-value gaps. Indexed but unstored
occurrences still advance those offsets. A value excluded by the mapping, its type or an indexing cutoff
contributes no tokens to that target. Store text only for values eligible for storage.

The ordinary unified-highlighter path stays fast when the sequences coincide. On a partially stored
stream, translate matches in the target's postings to eligible stored intervals. Where the primary field
lacks offsets and ordinary reanalysis cannot reconstruct the stream, use a private offset-bearing
highlight field produced from the same ordered token stream for that target. Capture/replay tokens once
for the affected field, preserving gaps and char-filter corrections. Keep this field out of scoring,
wildcard enumeration, public mappings and returned source. Return passages only for eligible intervals,
with the existing limits on characters and passages. Explicit and wildcard highlight validation retain
their respective error and skip behavior.

For the `moreLikeThis` operator (MLT), resolve every distinct searchable base/multi field once in the
requested scope. The shape of a document supplied in `like` describes the public path to search. With
keyword bases and a `words` standard multi on the literal spelling, both forms of the example document
`blue boat` must find the two documents `blue sky` and `blue sea`. Keep Lucene's term-frequency rules.
[String writer](../src/main/java/com/xgen/mongot/index/lucene/document/single/IndexableFieldFactory.java)
· [Effective analysis](../src/main/java/com/xgen/mongot/index/analyzer/wrapper/AnalyzerMapping.java) ·
[Highlighter](../src/main/java/com/xgen/mongot/index/lucene/LuceneUnifiedHighlighter.java) ·
[MLT field enumeration](../src/main/java/com/xgen/mongot/index/lucene/query/MoreLikeThisQueryFactory.java)

### Numeric facets, aggregation and sorting

Select boundary arithmetic from the effective numeric mapping. A single ordinary representation uses the
base revision's conversion and duplicate-boundary validation at every path depth. A logical path
admitting both V2 number representations uses exact BSON comparison against stored numbers. Reuse
`NumericBucketOrdinals` to project each encoding onto the same ordered bucket IDs, including adjacent
int64 values above 2^53. Every shard receiving the same mapping must select the same boundary policy
regardless of its first value or its current field metadata. Preserve the existing handling of legacy
numberFacet/dateFacet and index feature versions. Export must carry this choice when only one mixed-path
representation was observed.

Use the same bucket plan for ordinary facets, drill-sideways, grouped aggregations and partition
reduction. A document counts once per occupied bucket. Its unscoped default contribution is one when
none of its values match any range. Embedded facets operate on matching children of result parents,
deduplicate each parent per range and retain the existing scoped default rule for qualifying
missing/out-of-range child values. A parent can enter a range and the scoped default through different
children. Sum/average retain their single-value eligibility across columns and the existing restrictions
for multi-valued grouping.

Use one numeric comparison policy per logical sort or aggregation path, fixed by schema and generation.
For a new mixed path use the existing exact BSON number comparison in `MqlComparator`. Retain the
existing type brackets, missing/null placement, sort direction and tie-breakers. Ordinary paths and
old generations retain their established policy. The existing `MinMaxAccumulatorTest` explicitly pins
the old precision behavior. A global change to `SortUtil` would change that contract.

| Comparison site | How the policy reaches the result |
| --- | --- |
| Leaf collection and embedded sort | `MixedNumericLeafComparator` and `CompositeLeafComparator` compare keys for the Lucene queue, including bottom and top values. Embedded `MixedFieldComparator` reduces matching children through `BlockJoinReducedNumericDocValues`. Select physical readers per leaf and compare the chosen values under the same policy. Enable index-sort acceleration only if it proves the same ordering. |
| Partition merge, paging and native handoff | `SortValuesProvider` preserves the BSON sort keys. `Comparators.CustomSortComparator` independently compares them in the partition queue. Apply the same policy there and when reconstructing top values for `searchAfter` and `searchBefore`. Check native merge ordering and tokens, including stable ties, sparse partitions and page size one. Pin running cursors to their revision. For a token crossing an incompatible order change, preserve the old contract or explicitly reject it before resuming. |
| Numeric min/max | `DocValuesFieldReader` can select an exact extremum within a document. `MinMaxAccumulator.Extremum.replaces` compares across documents with `SortUtil`. `MinMaxSelection` compares partition results using exact BSON order. Give the collector the path's policy so that a later merge cannot lose the true minimum or maximum. Preserve existing empty and real-null shard results. |
| First/last from stored source | When source is requested, `FieldValueFetcher.StoredSourceReader` descends through BSON documents using the requested path components. Keep existing nested traversal, array behavior and stored-source inclusion rules. A public alias can match Lucene values whose source was omitted. Do not synthesize those values in a stored-source result. |

With BSON int32 IDs, the production routing function puts IDs 1 and 2 on partition 0 of two and
ID 3 on partition 1. Changing the smaller double's ID from 2 to 3 kept the wrong sort order. The
minimum stayed wrong with one partition and became correct with two. Test both **colocated** and
**split** pairs. The partition count alone does not establish which comparison the fixture exercised.
[Leaf comparison](../src/main/java/com/xgen/mongot/index/lucene/query/sort/mixed/SortUtil.java) ·
[Partition comparison](../src/main/java/com/xgen/mongot/index/lucene/Comparators.java) ·
[Extremum collection](../src/main/java/com/xgen/mongot/index/query/aggregation/MinMaxAccumulator.java) ·
[Partial result merge](../src/main/java/com/xgen/mongot/index/query/aggregation/MinMaxSelection.java) ·
[Legacy precision fixture](../src/test/unit/java/com/xgen/mongot/index/query/aggregation/MinMaxAccumulatorTest.java)

### Numeric function and boost scores

`LuceneQueryScorer` feeds both function paths and path boosts into the function-score factory.
`buildPathValuesSource` asks the query context for one representation. On the write side
`IndexableFieldFactory.addNumericSingleField` records the first eligible scalar per physical column.
Array values have a separate multiple-value path. The double scalar column needs
`LuceneDoubleConversionUtils.fromLong`. Reading sortable V2 bits or using the sum/average reader
would change score eligibility or decode the wrong value.

On a new mixed path bind both legacy-format scalar columns to the score expression. Use the sole
populated scalar when there is one, and apply the existing `undefined` behavior for missing and
array-only documents. **When both scalar columns are populated on one document, the proposed rule
gives int64 priority over double.** This makes the tie deterministic across BSON order, declaration order
and replay, and preserves the first accepted scalar within each individual column. It is a new policy
for mixed aliases. Choosing the first scalar in original BSON order across columns would require
additional writer evidence. Keep the existing score conversion and the path boost's multiplication by
the underlying score. Test both operators with a fixed base score, including sparse exports.

Range already builds separate long and double bounds. Keep operator-specific validation for range,
equals, in, near and vector filters. Reuse each selected predicate through search, metadata and
delete-by-query, including its dry run. Apply equivalent checks to geo point versus shape, token
normalization, dates, booleans, UUIDs and ObjectIds.
[Range factory](../src/main/java/com/xgen/mongot/index/lucene/query/NumericRangeQueryFactory.java) ·
[Function scoring](../src/main/java/com/xgen/mongot/index/lucene/query/LuceneFunctionScoreQueryFactory.java)
·
[Numeric bucket ordinals](../src/main/java/com/xgen/mongot/index/query/aggregation/NumericBucketOrdinals.java)
·
[Embedded facet defaults](../src/main/java/com/xgen/mongot/index/lucene/facet/ParentDedupedLongRangeFacetCounts.java)
·
[Scoped sort selection](../src/main/java/com/xgen/mongot/index/lucene/query/LuceneSearchQueryFactoryDistributor.java)

## Export, replay and statistics

Export is a static description of the refreshed, pinned generation. Preserve explicit declarations and
collect dynamic types and exact BSON key segments from live documents across all partitions. Include
scalar-only dynamic/named type sets in this rule. Preserve field presence for `exists` and null,
including skipped values, empty keys and children of `""`. Keep distinct embedded roots that share
dotted text. Replace/delete must retire the last dynamic spelling after refresh, including after merge
and restart. Reuse the branch's per-document observations, empty coverage marker, long-entry fallback
and bounded live-posting checks. Maintain a coverage marker for every document in a generation promising
exact dynamic export, including documents with no typed observations. In ordinary dynamic scopes,
account for the cost of recording scalar spellings even when the index has no vectors. Static fields
whose source meaning is already known can reuse the configured mapping. Collect evidence from all
partitions before deciding whether an older segment can be explained. Use the existing snapshot leases,
live-doc masks and bounded postings blocks for export. Source-document scans and full value-dictionary
scans would violate the existing export cost contract. Today `getIndexMappings` uses a statistics
snapshot only for definitions requiring observations. The other path reads published field infos.
Use the observation-capable route whenever exact spelling is promised. Partition readers are acquired
sequentially. Export describes that set of pinned readers and its schema revision, with the existing
retirement check. It cannot promise a single atomic cross-partition instant during concurrent writes.

**A static mapping sometimes needs query semantics that cannot be inferred from its visible fields.**
Consider a source that permits literal int64 and nested double, with only nested doubles observed. Its
exported `number` declaration could be byte-for-byte identical to an ordinary, single-double mapping.
The former needs mixed-path precision at an int64 boundary above 2^53. Path depth, surviving Lucene
columns and the presence of an unused type set cannot distinguish the cases.

The implementation carries the numeric policy on the existing `number` declaration. This scopes
the policy to the precise BSON declaration, including its embedded root, and follows the existing
mapping parse, external serialization and auto-embedding copy paths. A separate root-level
`querySemantics` path table would duplicate that information. For a source with only nested doubles
observed, the static representation is:

```json
{
  "dynamic": false,
  "fields": {
    "a": {"type": "document", "fields": {
      "b": {"type": "number", "representation": "double", "numericComparison": "bson"}
    }}
  }
}
```

The `bson` policy preserves BSON bucket boundaries and mixed numeric ordering. It does not change accepted
BSON inputs. Static exports carry it in both `mappingsJson` and `definitionJson`. Ordinary number
declarations omit it. A pre-layout generation exports `legacyInt64` or `legacyDouble` to retain its original sort policy and selected scalar score column, even if that column has no values in the replay. A frozen root-level `emptyIntegerJoinPaths` list preserves a join domain for which no eligible integer column survived export. The parser checks that every entry names a static path and rejects a conflict with an integer-only column. Analyzer definitions, synonyms and other index-wide dependencies travel in the
full definition. Older importers must understand the property to accept an annotated mapping.
[Derived mappings](../src/main/java/com/xgen/mongot/embedding/utils/AutoEmbeddingIndexDefinitionUtils.java) ·
[Standalone definition normalization](../src/main/java/com/xgen/mongot/standalone/catalog/StandaloneDefinitionValidator.java) ·
[Update classification](../src/main/java/com/xgen/mongot/standalone/catalog/IndexUpdateCompatibility.java)

The replay contract covers the same live source corpus, supported operations on exported paths, matching
feature/analyzer settings and equivalent indexing history. Assert exact hits, ordering, nested scope,
bucket membership and eligible highlight text. Compare deterministic scores under fixed layout and
corpus statistics. ANN graph construction and segment deletion history require separate
recall/order-tolerance tests. An exported mapping freezes dynamic acceptance to observed types. The
caller supplies the BSON documents to the new index. A schema revision that never backfilled old
documents may require replaying the revision history to reconstruct the same postings.

Statistics decode user-visible variants back to their public fields, record shared components once and
keep private metadata in index-owned/shared accounting. Distinguish no owner from the literal empty
field, including `paths:[""]`, filtering and pagination. Report observed live export evidence and
segment-level storage statistics according to their own contracts. Deleted data can still occupy disk.
[Snapshot exporter](../src/main/java/com/xgen/mongot/index/lucene/LuceneIndexMappingExporter.java) ·
[Observation encoding](../src/main/java/com/xgen/mongot/index/lucene/field/MappingObservations.java) ·
[Statistics collector](../src/main/java/com/xgen/mongot/index/statistics/LuceneStatisticsCollector.java)
· [Statistics contract](standalone-index-stats-design.md)

## Existing generations and deployment

- Persist an internal field-layout capability whenever a generation needs new text variants, highlight
  evidence, join fields or dynamic path coverage. Gate readers and writers through the generation
  format. Keep the existing analysis versions `LEGACY`, `TYPE_SET_SIMILARITY` and `SCOPED` meaningful.
  Catalog v5 already protects branch-specific definitions and scoring. Before writing newer data, fence
  older binaries using the catalog/journal **and** the physical generation's supported format, including
  pending initialization, update source and target records. Existing generations default to their
  persisted format on upgrade. Select a new layout on creation/rebuild when required. New readers must
  be available on each serving node before a new-format writer is enabled. Replicated indexes also
  require a durable native generation fence. At this head `IndexFormatVersion.create` accepts an
  unknown version after logging it. `IndexFormatVersionUpgrader` can drop noncurrent staged indexes
  and replace unsupported live ones. A parse failure can become a quarantined journal entry, which
  desired-state reconciliation can later remove. A version increment or new JSON property therefore
  provides no proven same-volume downgrade protection. Ship reader support ahead of writers. Test each
  supported predecessor on disposable stopped copies of live, staged and recovering generations,
  checking journal and file contents before and after startup and reconciliation. Where an older
  executable can mutate newer data, rollback requires a separate volume restored from a compatible
  stopped backup or a rebuild from source.
- Reopen ordinary data under its original encoding and scoring. For older ambiguous data, allow
  operations whose safety is provable. Old V3 typed/presence postings may prove the spelling exists but
  cannot identify which occurrence supplied a rounded integer or a particular highlight offset. Reject
  an ambiguous integer join or explicit highlight with the path and recovery action when evidence is
  insufficient. Keep safe domains and queries available under their established semantics. Wildcards
  retain their documented skip rules. Never publish partially resolved membership or invented highlight
  text.
- If an old generation already established incompatible string field options, a binary upgrade cannot
  change that Lucene field in place. Report the colliding public path, both options and the need for a
  new generation before accepting an incompatible update. Preserve the normal failure and retry rules
  for a write against that generation, including replication checkpoint handling. An upgrade must never
  silently acknowledge a document that failed to index.
- An in-place update must preserve all existing physical meanings, including the proof that a reusable
  integer column is lossless. Adding a contributor that invalidates a proof, changes routing of an
  existing field, changes fixed writer capabilities, or needs backfill makes the update rebuild-required.
  `SingleLuceneIndexWriter` selects its vector writer and observation flag at open. Replacing its
  resolver and analyzer in place cannot switch those emitters or add missing evidence to old documents.
  Classify these changes as a rebuild under `AUTO` and reject them under `REQUIRE_PRESERVE`. Prepare
  against the target definition, recheck the expected revision at publication, and preserve the prior view for pinned
  queries, cursors and foreign readers. Reuse existing ownership locks and retirement rules.
- Keep both ingestion owners on the shared Search implementation. Standalone starts without a MongoDB
  connection. A configured source enables replication alongside local gRPC indexes. Use per-index
  authorization, generation fences and the existing restart/recovery paths. A standalone rebuild needs
  an available source corpus and explicit operator coordination for data replacement. Keep the existing
  `REQUIRE_PRESERVE` refusal, `AUTO` classification, and explicit empty-rebuild behavior. Reconcile
  initial-sync/retiring generations through the existing catalog and journal recovery rules. A
  replicated rebuild follows native synchronization and resume-token handling. Preserve conventional
  MongoDB management, `$search`, `$searchMeta`, paging and explain.
  [Schema updates](standalone-index-update-design.md) · [Coexistence](coexistence-mode.md) ·
  [Native change planning](../src/main/java/com/xgen/mongot/config/manager/ConfigManagerChangePlanner.java)

[Native format parsing](../src/main/java/com/xgen/mongot/index/version/IndexFormatVersion.java) ·
[Startup upgrade and drop](../src/main/java/com/xgen/mongot/config/manager/IndexFormatVersionUpgrader.java) ·
[Quarantine reconciliation](../src/main/java/com/xgen/mongot/config/manager/DesiredConfigStateUpdater.java)

## Acceptance cases

Use literal expected values as the oracle. Execute each applicable case against the dynamic index and a
second index populated from its static export. Equality between those two responses is an additional
assertion.

| Fixture | Required observation |
| --- | --- |
| Fractional `42.75` and integer `42` in the two aliases, foreign key `42` | Only the qualifying integer document joins. Reverse local/foreign roles. Exercise both local execution strategies, self-join and multi-valued keys. Ordinary numeric search still sees its configured conversion. |
| Literal string uses docs-only postings, nested string uses offsets, then repeat with opposite norms | Index creation and both writes succeed under the proposed variant layout. The two texts and their unrelated vectors remain queryable. Reverse both declaration and insertion order, then put both spellings in one document. |
| Literal `LEFT` precedes nested `blue`, and only the nested declaration has stored multi `exact` | The marked hit text for `exact` is exactly `blue` in both BSON orders. Repeat with a missing multi, `store:false`, multiple stored siblings, a char filter that changes offsets, phrase slop, arrays and passage truncation. |
| MLT input `blue boat`, keyword bases, literal-only standard multi | Original and replay independently return the IDs for `blue sky` and `blue sea`. Both input spellings work. A direct query on the multi is the positive control. |
| Embedded child values 8 and 1, declared int64/double aliases, scoped sort enabled | Parent IDs sort as `[2,1]` ascending and `[1,2]` descending when only the literal spelling was written. Repeat with both encodings, no child match, tied values, two partitions and a page boundary. Also test the disabled feature. |
| Plain static root and nested int64 fields, values `[1,2,1]`, boundaries `[1.5,2.5]` | Both return the base behavior, bucket count 2 and default count 1. A genuinely mixed alias with only int64 observed retains exact BSON behavior, count 1 and default 2, including replay. Also test adjacent integers above 2^53, negative/fractional bounds, NaN/infinities and collapsed boundaries. |
| Scalar-only type sets, literal `"a.b":1` and nested `a.b = 8` | Export contains both exact paths. Buckets `[0,5,10]` count `[1,1]` before and after replay. Delete/replace the last literal occurrence and verify the next refreshed export. |
| Earlier five findings | Invalid explicit 3D literal followed by valid 2D nested vector yields the valid hit in both orders. Keep the existing seven-document fixture’s counts `[4,2,2]`, sum `9` and average `4.5` as independent expectations. Assert the metric from a typed literal alias, exact highlight text, and observed vector representation for `""` including the configured `.child` after replay. |
| Native update of literal `"a.0.b"` with a closed root | Wait for a later write on the same index. The old token must have zero hits and the new token exactly the updated ID. Cover updated/removed fields and truncated arrays, with and without disambiguation, real arrays and numeric string keys, scan/catch-up, steady state and restart. A full replacement is the control. Verify a standalone index keeps accepting writes in that process. |
| Function path and path boost on int64 7, double 9, missing and array-only input | Function scores by ID are `[7,9,1,1]` when `undefined` is 1. For boost, multiply the fixed base score by those factors. Test sparse replay and both spellings on one document under the proposed tie rule. |
| Mixed numeric sort with opposing secondary key and a page boundary | For int64 9007199254740993 (ID 1) and double 9007199254740992 (ID 2), expect ascending `[2,1]` and descending `[1,2]`. Repeat with ID 3 replacing ID 2 to force a partition merge. Assert BSON key types and IDs on each page forward and backward through standalone and native search. |
| Bucket min/max over those values across documents | Expect the double minimum and int64 maximum in the same bucket with either partition placement. Reverse the values' arrival order and check a maximum that the old comparison could discard. Check shard merge, absent metrics and actual null. |

Add a small independent BSON-level reference evaluator for the test corpus. It should work from literal
segments, original BSON types and fixture declarations, without calling the production resolver or
exporter. Generate permutations of declared/observed spellings, values in the same and separate
documents, missing/null/empty keys, array ancestry, root/embedded scope, and one/two partitions. Exhaust
the small high-risk cases above. Use fixed-seed pairwise cases for the larger combinations. Keep a
standalone ordinary mapping and a MongoDB-backed ordinary mapping as controls. Changing BSON key order
should affect only outcomes with documented traversal order, such as choosing between two valid vectors
in one document. Use `VISIBLE` or an explicit refresh for query assertions and a commit before
crash/reopen assertions.

Exercise first-write concurrency with a failed analyzer and mismatching dimensions, partial partition
commits, a failed replacement, merge, restart, empty/sparse partitions, old bare-integer vector
checkpoints and mixed older/newer observation segments. Check exact vector IDs, filters, ANN
type/quantization selection, wrapped empty count/explain, non-vector fields on skipped vectors and
idempotent retries. Check old stored-source, token/geo/autocomplete and analyzer/similarity fixtures.
Run new and old revisions side by side for in-place updates and cursor continuation.
[Writer and recovery tests](../src/test/unit/java/com/xgen/mongot/index/lucene/SingleLuceneIndexWriterTest.java)
·
[Older segment export tests](../src/test/unit/java/com/xgen/mongot/index/lucene/LuceneIndexMappingExporterTest.java)
·
[Public gRPC fixtures](../src/test/unit/java/com/xgen/mongot/standalone/server/StandaloneGrpcServerTest.java)

## Implementation order and merge gates

### Impact analysis for the current fixes

| Finding and path to exercise | What must start working | What could regress |
| --- | --- | --- |
| MongoDB update description → initial-sync/steady-state filter → indexed replacement | A literal dotted key containing a numeric component must refresh on update or removal. | Real array indexes, numeric string keys, view updates, stored source, auto-embedding and unrelated-path filtering. |
| BSON scalar → scalar DocValues → function expression or path boost | Both numeric representations contribute eligible scores on new indexes and their replays. Legacy export chooses one score column from the public query path for every spelling. | Existing older-generation scores, first scalar per column, array-only and missing defaults, multiplication by the underlying score. |
| Scoped sort validation → child filter → parent reduction | Selecting one sparse physical column from a schema admitting two must succeed. | Feature gating, child scope, missing children, single-number/date/token sorts and type validation. |
| BSON sorting → leaf queue → partition queue → continuation | Distinct int64 and double keys retain exact ordering before applying secondary keys. | Ordinary sort order, null placement, equal-key tie breaking, descending order, existing token formats. |
| Bucket reader → per-document extremum → bucket accumulator → partial merge | A minimum or maximum must be independent of whether the two documents share a partition. | Old-generation ordering, real null, absent metrics, multivalued documents and nonnumeric brackets. |
| Facet definition → bucket arithmetic → static export and parse | Ordinary nested and flat int64 fields agree. Sparse mixed aliases retain their own boundary policy after replay. | Legacy number/date facets, default buckets, embedded parent deduplication, single-double precision and definition round trips. |
| String mapping → example traversal → MoreLikeThis field list and analyzer | Every searchable multi on either spelling can supply terms. | Base fields, unindexed input, analyzer precedence, term frequency and Lucene's minimum document frequency. |
| BSON integer → local points and foreign DocValues → join planner and membership | Fractional values sharing an int64 column must never join. Reverse the local and foreign roles. | Valid int64 keys and arrays, token/ObjectId domains, self-joins, sparse partitions and legacy data. |
| BSON string → Lucene field layout → analysis and query | Accepted mappings with differing postings or norms must ingest and search both spellings in either order. | Position requirements, ordinary scoring, multi analyzers, compatible layouts, old segments and unrelated fields in the same document. |
| String occurrence → stored values and matched offsets → passage | The hit text for the eligible multi must be exactly the matched value. | Multi-only storage, unstored siblings, repeated values, ordering, corrected offsets and ordinary highlighting. |
| Scalar-only dynamic write → live observations → export → static reindex | Literal and nested spellings survive independently without a vector declaration. | Legacy-segment checks, deletion and restart, explicit fields, empty keys, resource use and generation updates. |

The standalone update classifier also protects existing generations. For a new leaf under a closed
document, it checks earlier contributors to the same public name, including a literal key admitted
by a dynamic ancestor. Adding a matching default string preserves the index. Introducing a different
numeric representation or postings layout requires a rebuild. Existing root-level multi additions
and query-analyzer updates keep their compatible-update behavior when existing storage still serves
them. The catalog tests cover each decision. [Update compatibility tests](../src/test/unit/java/com/xgen/mongot/standalone/catalog/IndexUpdateCompatibilityTest.java)

The preceding five fixes remain controls for every affected slice. Their independent expectations are
in the acceptance table above. The persisted-generation check also seeds data with the predecessor
binary and compares both per-document scores after a real restart and static replay. Testing only a
newly created static index with a hand-written legacy annotation misses disagreements between the
exporter’s literal and nested visits. The two-binary test also verifies that the older launcher
refuses a stopped copy of a version 6 catalog and leaves every file byte-for-byte unchanged.
Run it from the repository with the Python client installed and the two extracted standalone packages.

```shell
python scripts/tests/community/bson_path_upgrade_test.py \
  --predecessor /path/to/c22e261a/mongot-standalone \
  --candidate /path/to/candidate/mongot-standalone
```

[Packaged upgrade regression](../scripts/tests/community/bson_path_upgrade_test.py)

1. Land the independent expectations for all review rounds. Fix native update admission separately,
   verify catch-up and steady state, and document recovery for already-stale replicated generations.
   Inventory each single-definition lookup, hard-coded physical name, analyzer selection, sort
   optimization and statistics/export decoder. Classify each caller by the evidence it needs. Keep genuine
   single-answer uses.
2. Introduce contributor enumeration and typed read plans behind existing package interfaces. Correct
   MLT, scalar score selection, numeric comparison through collection and merge, and scoped sort.
   Restore ordinary facet controls. Put conservative
   eligibility checks on older ambiguous joins and highlights. Verify the original vector planner,
   decoder and commit/recovery cases at this stage.
3. Implement and version the writer layout and matching readers together. Wire string variants through
   analysis, query and explain. Wire exact join columns through both sides and both execution
   strategies. Implement the highlight evidence and assert its offset intervals. Retain the old-format
   write path during development until export and all readers understand the new format. Test compatible
   schema publication and the supported downgrade or separate-volume restore procedure before enabling
   new-format writes.
4. Complete exact scalar/vector/presence export, typed read annotations, stats attribution and
   old-segment verification. Round-trip through native management, standalone validation/normalization,
   journal restore and both source and bundled schema fixtures. Check definition equality and update
   classification with and without the annotation. Add the fork overview and syntax/upgrade examples to
   the root README and standalone documentation when the implementation lands.
5. Validate the packaged binary without MongoDB, via a real replica set and MongoDB's own aggregation
   pipeline, and with simultaneous replicated and gRPC ingestion into separate indexes. Repeat the wrong
   join and highlight, native update admission, sparse numeric replay, split-partition paging and generation restart through the appropriate public
   endpoints. For ordinary features, compare with the fork base and a pinned official MongoDB/mongot
   deployment on the same corpus. Run outage/re-election and official-image replacement regressions for
   shared format/lifecycle changes. Check auth and index ownership, free test volumes, and report any
   untested deployment. [Coexistence regression](../scripts/tests/community/coexistence_test.py) ·
   [Docker replacement regression](../scripts/tests/community/docker_compatibility_test.py)

Check that the regression suite detects the original implementation mistakes. In a test build,
substitute the first matching declaration for full enumeration, route every multi to its base, or
select facet arithmetic from path depth. Each substitution should fail its specific expected-value
test. The release record should name the failing/passing cases and versions of the fixtures and
binaries so the next review can distinguish a newly introduced behavior from an older gap.

Before adopting the layout, benchmark the base and candidate on ordinary static, ordinary dynamic,
alias-heavy and long/deep path corpora. Measure write/commit throughput, extra fields and bytes, heap,
export time after deletes, scope-resolution work, join scan/seek and highlight/query latency. Include
growth of per-generation dimension checkpoints after many distinct vector paths are replaced or deleted.
Bound admission through the existing indexing/resource-limit mechanisms. Evicting a durable binding to
reclaim memory would change which dimensions future writes can accept. Charge private structures to
physical resource budgets while keeping public field counts intelligible. Exercise cancellation, reader
release, field limits and cache eviction. Compare default deployment behavior separately from workloads
that require provenance. Record results and agree on acceptable overhead before rollout.

**Format decision.** The proposed design adds narrow, generation-versioned Lucene evidence and portable
query semantics for exports. A smaller reader-only patch can reject unprovable operations on old data.
It cannot recover lost integer provenance, enforce incompatible postings layouts or distinguish the two
identical-looking static numeric mappings. Review the physical layout and export schema together.
Deliver the reader, writer and replay changes in independently reviewable slices, with all three
available before producing new-format indexes.

The baseline failures above were reproduced at `c22e261a`. The paired expectations in the impact
analysis apply to the implementation. To repeat the sharded numeric fixture, configure each
mongot with its shard replica set and the common router, split the test collection between the two
fixture IDs, and run the numeric paging and extremum queries through `mongos`. The native fixture
asserts IDs and BSON types independently of the Search responses being compared.
[Native regression fixture](../scripts/tests/community/integer_join_e2e_test.py)

## Verification of the implementation

### Follow-up review at d961e65e

[Issues #13–#18](https://github.com/beardsandbeers/nomongo-t/issues/19) record six
additional failures. The table traces each decision through its caller and consumer and
identifies the observations needed to verify the follow-up.

| Issue | Caller, assumption and consumer | Correction and preservation evidence |
| --- | --- | --- |
| #13 | The gRPC update service asks the catalog to classify the revision. It assumes a compatible change leaves all old encodings and stored-value routes usable. The catalog consumes the answer to retain or replace the generation. | A new multi can use a new field with no backfill. Assert the generation, base hits and unrelated hits through both update modes. Preserve rejection if an existing multi's field name, analyzer or stored-value route would change. |
| #14 | Catch-up and steady-state replication call the same update filter. Without exact BSON components, the path can refer to an indexed GeoJSON ancestor. The decision controls whether the writer receives the source document. | Admit geo descendants in the fallback. Observe the actual update and its searchable barrier. Retain exact literal paths, array indices, stored source, unrelated closed siblings and concurrent standalone writes. |
| #15 | Mapping export pins the readers and combines current evidence with older Lucene fields. A presence term can only validate an already established spelling. The exported definition supplies the static writer. | Recover admissible flat typed evidence across all leaves before checking unresolved terms. Reverse commit and partition order. Preserve deleted-witness and ambiguous dotted-key rejection. |
| #16 | The MLT builder selects terms and Lucene scores the resulting clauses. The frequency threshold applies to distinct documents for one public base or named multi. | Count the union across that target's layouts and search every layout once a term qualifies. Check 1+1, 2+1 and one document containing both spellings. Retain the native Lucene implementation for ordinary targets. |
| #17 | Export freezes observed types, while phrase validation also needs to know whether the source had an eligible positions layout. The parser passes the resulting query to Lucene. | Preserve empty position capability separately from postings and ingestion. Check ordinary docs-only validation, sparse and dense phrase results, quoted query strings, restart and re-export. |
| #18 | The highlight resolver supplies physical field names. Lucene loads stored text and evaluates offsets before merging passages for one public path. | Debit one ordered character budget per requested path or multi, including across layouts. Verify both BSON orders, partial storage, separate passage limits and the single-layout control. |

The regression fixtures assert document IDs after running the public operations. The
standalone fixture checks both catalog modes before and after restart, an MLT term in
two layouts versus two occurrences in a single document, sparse and dense phrases,
and exact highlight text under the character and passage limits.
[gRPC regression suite](../src/test/unit/java/com/xgen/mongot/standalone/server/StandaloneGrpcServerTest.java)

The native fixture witnesses MongoDB 8.3.17's coordinate update events, waits for an
independent write on the same index and queries both coordinates. It also checks split
MLT, frozen phrase capability and highlights through MongoDB, alongside concurrent
standalone writes. The two-binary upgrade fixture takes the actual 0.9.0 launcher and
the candidate, varies commit order and partition placement, and checks exact
`exists` and `text` results after replay. [Native fixture](../scripts/tests/community/integer_join_e2e_test.py) ·
[Two-binary fixture](../scripts/tests/community/bson_path_upgrade_test.py)

The 57 selected Bazel targets passed, including 1,227 reported test cases and one
pre-existing ignored case. The source and bundled schema target runs included the
static base and multi replay definitions. The suite also verified that the
marker is rejected on postings that already carry positions and in dynamic type
sets.

The rebuilt package passed 29 checks against MongoDB 8.3.17, including the two
coordinate events and the shared string query checks. It also passed standalone
0.9.0 upgrade and static replay for both commit orders and partition placements,
and the eight official-image replacement checks with MongoDB 9.0.8 and MongoDB
Search Community 1.78.0. Both Java deploy archives in the replacement image
matched the rebuilt package by SHA-256. The sparse phrase marker survived candidate
restart. Opening a stopped copy with `d961e65e` failed before changing any file.
The coexistence fixture passed its restart, outage, source isolation and ownership
recovery checks. All seven focused targets passed again after the final build.

### d961e65e verification

All 57 selected Bazel targets passed. Their XML reports contain 1,218 executed cases and one
pre-existing ignored minimum-format field-limit test. The run covers the writer, query operators,
partition merging, export, statistics, change streams, catalog, standalone server, and source and
bundled schema validation. The standalone package built from the tested tree. Both Java deploy
archives in the replacement container matched the packaged archives by SHA-256. Repository
Checkstyle reported 56 existing diagnostics on the touched Java files, down from 63 at `c22e261a`,
with no newly introduced diagnostics.

- The executable from `c22e261a` wrote and committed both BSON spellings before shutdown. The
  candidate reopened the original and reproduced its scores of `1` and `9` after static export
  and reingestion. A new generation over the same documents scored `7` and `9`. The predecessor
  then refused the stopped version 6 copy, and the SHA-256 hash of every file matched its value
  before the attempt. A flat legacy field can supply its own typed live-value evidence. An
  unmatched dotted name, embedded name, or presence term alone still requires exact coverage.
  Regression tests delete the last known spelling in a second partition and the last old document
  in a segment interleaved with current writers. [Segment export tests](../src/test/unit/java/com/xgen/mongot/index/lucene/LuceneIndexMappingExporterTest.java) · [Two-binary fixture](../scripts/tests/community/bson_path_upgrade_test.py)
- MongoDB 8.3.17 passed 26 native checks with simultaneous gRPC ingestion. The changed literal
  key lost its stale hit. Integer joins excluded the fractional alias in either role, and the
  multi highlight marked exactly `blue`. The first and last pages, minimum, and maximum were
  checked with two Lucene partitions. A separate `mongos` run routed the adjacent int64 and
  double to different shards and verified the forward and backward pages and BSON-typed extrema.
  [Native fixture](../scripts/tests/community/integer_join_e2e_test.py)
- A three-member MongoDB 8.3.17 replica set elected a different primary. A changed literal key on
  that primary replaced the old search hit before a subsequent indexed write, and a simultaneous
  gRPC write reached the local index. The existing coexistence fixture also passed its outage,
  restart, existing-data adoption and local recovery cases. [Coexistence fixture](../scripts/tests/community/coexistence_test.py)
- The official image replacement fixture passed all eight checks with MongoDB 9.0.8 and MongoDB
  Search Community 1.78.0. It switched only the Search image, retained index identity and vector
  results, caught up on writes made during downtime, and continued serving paging and explain
  after restart. [Replacement fixture](../scripts/tests/community/docker_compatibility_test.py)

The final packaged executables each indexed the same 2,000 documents per mapping in two batches
of 1,000, with the last batch committed. The measurements sum the files in each stopped Lucene
index directory.

| Mapping | Predecessor bytes | Candidate bytes | Predecessor / candidate segments |
| --- | ---: | ---: | ---: |
| Ordinary static | 63,729 | 63,729 | 1 / 1 |
| Ordinary dynamic | 178,207 | 188,722 | 1 / 2 |
| Mixed aliases | 122,115 | 130,588 | 1 / 2 |

The static sample was the same size. The dynamic sample grew by 5.9% and the mixed sample by
6.9%. These differences include the extra segment in each candidate index as well as the new
mapping evidence. Capacity and latency at production scale require a representative corpus,
commit cadence and load profile.
