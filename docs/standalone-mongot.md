# Running mongot in push mode

The standalone executable uses mongot's ordinary Lucene indexes, BSON mapping validation,
text/vector readers, and cursor manager. Without `syncSource`, it does not connect to MongoDB. Adding a MongoDB source starts
both ingestion paths in one process; see [dual ingestion](coexistence-mode.md). It stores content
only through Lucene, including `storedSource` when explicitly configured in the index schema.

## Build and run

```sh
make build.deploy.standalone
tar -xzf bazel-bin/deploy/mongot-standalone.tgz -C /tmp
cd /tmp/mongot-standalone
./mongot-standalone --config standalone.yaml
```

The archive includes Java 21, native libraries, the API schema, and example configurations.
It also includes the native `mongot` launcher for [replication and standalone indexes together](coexistence-mode.md).
Docker build and TLS bootstrap instructions are in [the container guide](../deploy/standalone/DOCKERHUB.md).

## Configuration

```yaml
storage:
  dataPath: ./data
server:
  grpc:
    address: 127.0.0.1:27029
ingestion:
  maxInFlightRequests: 64
  maxDocumentBytes: 16777216
  maxNestingDepth: 100
  maxBatchDocuments: 1000
  maxBatchBytes: 33554432
  maxQueuedBytes: 268435456
  minFreeDiskBytes: 268435456
  commitIntervalMillis: 1000
querying:
  refreshIntervalMillis: 1000
```

Join memory admission defaults to one eighth of the JVM maximum heap across queries and
cursors, with one eighth of that pool available to each query. Set
`querying.joins.maxConcurrentBytes` to override the pool; an omitted `maxQueryBytes` derives
its allowance from that effective pool. Both fields also accept explicit byte limits.
`MONGOT_JOIN_MAX_QUERY_BYTES` and `MONGOT_JOIN_MAX_CONCURRENT_BYTES` override the respective
YAML values at startup. Explicit limits must be positive integer byte counts; see
[join limits and errors](join-design-guide.md#limits-and-errors).

Non-loopback listeners require TLS and bearer authentication. Paths resolve relative to the YAML file.
Unknown and duplicate configuration keys are rejected. Configure index grants by ObjectId hex ID:

```yaml
server:
  grpc:
    address: 0.0.0.0:27029
    tls:
      certificate: server.crt
      privateKey: server.key
    principals:
      - name: admin
        tokenFile: admin.token
        roles: [catalog, write, query]
        indexes: ['*']
      - name: reader
        tokenFile: reader.token
        roles: [query]
        indexes: ['REPLACE_WITH_INDEX_ID']
```

Tokens contain 32–4096 non-whitespace ASCII characters. Creation and instance status require a
wildcard grant. Catalog, write, and query roles are separate. Cursor access is scoped to the
principal and index. RPC concurrency, aggregate queued bytes, deadlines, batch sizes and cursor
count are bounded. Disk admission checks free space for Lucene.

## Backpressure and overload

Admission is bounded in memory. Defaults allow 64 running or queued dispatched RPCs and
256 MiB of aggregate serialized request payloads, using up to eight shared workers and a bounded
worker queue. These are request accounting limits, not a total JVM memory limit: protobuf decoding,
BSON conversion, Lucene buffers and responses also consume memory. Transport admission additionally
allows `maxInFlightRequests + 16` ordinary calls and reserves eight additional calls for KillCursor.
It caps each inbound message at
`maxBatchBytes + 65536` bytes.

The transport enforces the earlier of the client deadline and `maxRpcDurationMillis` for
standalone calls on either listener. A client that omits its own deadline can receive
`CANCELLED` when the server timeout closes the stream. Work already running continues to
count against the request and byte limits until it finishes.

When the request-count, payload-byte, transport-call or worker-queue limit fills, new calls fail
with gRPC `RESOURCE_EXHAUSTED`. Disk headroom exhaustion also rejects writes with that status.
Use bounded client concurrency and exponential backoff with jitter. Clients perform no automatic
retries; preserve ordering against newer writes when retrying replacements or deletions.

Indexing runs synchronously on the RPC workers. Slow Lucene writes hold admission capacity until
they finish, so the limits eventually reject excess traffic instead of growing a persistent queue.
Concurrent ingestion batches run outside the catalog monitor, including batches targeting the
same index. Background commits run independently of writes, with per-generation commit coordination.
KillCursor uses a dedicated worker with eight request slots and a total byte budget of 64 KiB
or the configured in-flight byte limit, whichever is smaller. This lets a client stop its own
cursor while queries occupy every regular worker or request slot. Lucene
indexing, analysis, refresh and commit can still compete for CPU, memory and disk resources.
There is no adaptive or per-index rate limiter. Document writes observe client and server deadlines
between documents and before queued work starts; they do not interrupt a Lucene write, refresh, or
commit in progress. Search and GetMore propagate the current RPC's cancellation to Lucene scans and
metadata counting. Each GetMore uses its own RPC context and deadline.

GetStatus exposes the `standalone.rpc.inflight`, `standalone.rpc.bytes`, `standalone.rpc.queued`
and `standalone.rpc.rejected` metrics. The release checks cover functional RPC behavior, TLS,
index authorization and committed crash recovery. They are not a sustained saturation benchmark.

The Docker `mongotctl health` probe checks the Operations service. All four standalone
services report `NOT_SERVING` while reconciliation prevents writes, and return to `SERVING`
when reconciliation recovers. The dedicated listener also reports this state for the aggregate
health check. A shared listener reports native readiness for its aggregate.

## API

The authoritative [protobuf schema](../src/proto/standalone/v1/standalone.proto) defines:

| Service | Operations |
| --- | --- |
| CatalogService | CreateIndex, GetIndex, GetIndexMappings, GetIndexStats, GetIndexFieldStats, ListIndexes, UpdateIndex, DropIndex |
| DocumentService | Upsert, Delete, DeleteByQuery |
| QueryService | Search, SearchMeta, VectorSearch, GetMore, KillCursor |
| OperationsService | GetStatus |

Create an index by name, explicit type (`SEARCH` or `VECTOR_SEARCH`), and user mapping BSON.
Poll GetIndex until `READY`. BSON uses the ordinary mongot schema, such as
`{mappings: {dynamic: true}}` for text or
`{fields: [{type: 'vector', path: 'embedding', numDimensions: 3, similarity: 'cosine'}]}` for vectors.
An equivalent CreateIndex with the same name returns the existing index; a conflicting definition
fails. Index names are instance-wide. Standalone has no fixed index count limit. Practical capacity
depends on available memory, disk space, file descriptors, and workload.

`GetIndexMappings` exports a ready search index's configured mappings merged with dynamic types
found in Lucene metadata, with `dynamic: false` at every document level. It returns the mappings
and a complete reusable public index definition as Extended JSON, along with the generation and
active revision. Readers are refreshed before the snapshot. If an in-place schema update crosses
the snapshot, the server retries once using the requested generation. A second such update
returns `UNAVAILABLE` and the client can retry the export. The `catalog` role and index access
are required. See [the mapping export example](../clients/README.md#export-a-dynamic-mapping) for
creating a static index and the limits of metadata-based inference.

For a copy you intend to recreate, set `return_definition_bson: true` and pass the response's
`definition_bson` bytes directly to `CreateIndex`. This preserves literal field names such as
`$date` that a JSON reader can interpret as type tags. It also preserves the priority of sort
keys such as `"10"` followed by `"2"` that JavaScript objects enumerate in numeric order.
The response includes only the requested encoding. An older server can ignore the request
option and return empty bytes. The matching clients detect this. Check for nonempty bytes
when using a generated stub directly.

A static export can include two standalone options when projecting a dynamic mapping would
change the meaning of dotted names.

- `"indexSortSourcePaths":{"r.s":[["r","s"]]}` selects the nested declaration for the
  physical index sort. `[["r.s"]]` selects a literal dotted name. If several spellings
  contributed, keep their order. The selection applies to the named sort key only. Both
  spellings remain searchable. The separate `mappings_json` omits this top-level option.
- `"mappings":{"returnScopeSourcePaths":[["r.a"]], ...}` preserves which embedded declaration
  determines whether a query may return children from `r.a`. Each declaration retains its
  own stored fields. Re-exporting a static mapping keeps explicit selections in their
  original order, even when the default would select the same declaration.

Keep these options with the exported definition. They require a standalone reader that
supports catalog version 9. Native catalog create and update commands reject them.

Upsert carries an `index_id` and an ordered batch of complete BSON documents. Every document
requires an `_id` (string, ObjectId, int32 or int64). Replacing the same ID removes the previous
indexed fields; omitted fields disappear. Delete carries an `index_id` and BSON wrappers
`{_id: value}`. Missing IDs succeed; the response counts processed IDs, not prior existence.
BSON ID widths are preserved. Invalid BSON, duplicate field names, unsupported IDs, excessive
nesting and IDs exceeding Lucene's term limit fail validation before the batch is applied.
Existing mongot mapping rules determine which fields produce indexed values; a successful write
does not guarantee that a mismatched field value was indexed.

Release 0.7.0 defaults Upsert and Delete to `INDEXED`: the batch is applied without waiting
for reader refresh or durable commit. The default refresh and commit intervals are one second.
Explicit `VISIBLE` waits for search visibility; `COMMITTED` waits for durability. Use matching
0.7.0 client bindings to transmit explicit `VISIBLE=0`; older bindings omit it and therefore use
the new default. See the [ingestion guide](standalone-mongot-grpc-guide.md) for protocol details.

Concurrent requests can index through up to eight bounded RPC workers, including into the same
index. Documents within each batch execute in order; concurrent batches can interleave. Sequence
writes and retries affecting the same IDs when order matters.

A write targets exactly one index. For multiple text/vector indexes, the caller submits content
to each index. There is no fan-out, cross-index transaction, collection, document read API,
strict INSERT, request-ID deduplication, or replay endpoint.

### Vector fields in Search type sets

A Search index can discover single-valued BSON binary subtype 9 vectors at the root or inside
ordinary documents. This example uses scalar quantization and learns dimensions per path.

```json
{
  "mappings": { "dynamic": { "typeSet": "embeddings" } },
  "typeSets": [{
    "name": "embeddings",
    "types": [{ "type": "vector", "similarity": "cosine", "quantization": "scalar" }]
  }]
}
```

Set `numDimensions` on the vector entry to require that length at every matching path.
When omitted, the first successfully indexed vector at each path sets its length for the
local index generation, across partitions and restarts. Subsequent vectors of a different
length at that path are skipped. When literal and nested BSON keys in one document share a dotted
path, the first valid vector of the accepted length is indexed. An explicit Search vector
mapping at that dotted path supplies the encoding for compatible BSON vectors discovered through
the type set. Independently built indexes can learn different lengths if their input mixes
dimensions. A vector query on a shard that has yet to observe the path returns an empty local
result. Numeric arrays require an explicit static vector mapping.

For dynamic Search mappings, Lucene records each distinct combination of field type and BSON key
segments with the IDs of the documents that contain it. Mapping export reads these combinations
once per segment. On segments with deletions, it checks matching IDs for a surviving document
when the document frequency alone cannot establish that one survives. The literal key `"a.b"`
and the nested path in `{"a":{"b":1}}` have separate entries. Each spelling can hold both a string
and a vector. Replacing or deleting its last occurrence removes that spelling from the next
refreshed export. Embedded document mappings that use a vector type set also record the BSON
spellings of their scalar fields.

Exported vector fields use `bsonVectorOnly: true`. Numeric arrays require an ordinary static
vector mapping. A wrong-length vector at an explicitly mapped spelling leaves the other spelling
eligible in the same document.

When creating or updating a Search index, explicit `vector` and legacy `knnVector` declarations for
two spellings of the same path must use the same effective specification. For example, match
`numDimensions` on a `vector` declaration with `dimensions` on a `knnVector` declaration and use
the same `similarity` on both.

### BSON path aliases

A query for `a.b` can select both `{"a.b":7}` and `{"a":{"b":9.0}}`. The same declarations
govern gRPC ingestion and MongoDB replication. On current generations, an integer equality join
includes BSON int32/int64 values written by an integer-only declaration. If another declaration
rounds doubles into int64 on that path, the writer maintains a separate lossless join column.
A generation written before this layout requires a source rebuild to use such an ambiguous join.

A range facet on `a.b` can count values from both spellings even if one uses `numberFacet` or
`dateFacet` and the other uses `number` or `date`. A string facet can combine `stringFacet`
and `token` values from different spellings when token faceting is enabled. Each document counts
once per occupied bucket. When a spelling defines both a legacy facet and a modern type, that
spelling retains the ordinary precedence for a co-declared field. For example, a legacy
`numberFacet` with `indexDoubles:false` still excludes doubles from that spelling while the
other spelling can facet on doubles.

Some co-declared mappings need separate facet DocValues to preserve which values are eligible.
Two legacy range-facet declarations can also need separate storage when one document supplies
values under both spellings.
If a query reports that an older generation needs a rebuild for a mixed facet, rebuild from
the source documents. Standalone catalogs using these new columns require this version of
mongot or later.

`moreLikeThis` selects eligible terms across all local partitions of a Search index, including in
a Search `vectorSearch.filter`. Term selection uses the population of each searched field when
ranking candidates.

For a numeric function score or path boost, a scalar in either numeric column supplies the value.
If both columns have scalars in the same document, the integer column has priority. Missing fields
and array-only inputs use the operator's `undefined` value. Incompatible string postings and norms
use distinct Lucene fields on the shared logical path. A phrase must match within a field with
positions. When an export retains only docs or freqs postings for a phrase-capable path, it can
carry `"emptyPhrasePositions":true`. This preserves successful empty phrase results on replay
without indexing additional values. MoreLikeThis counts documents across the layouts of the same
logical field or multi. Highlighting uses one character budget for each requested path or multi
and visits its eligible stored values in BSON order. Separators between eligible stored strings
count toward the budget, including separators next to a stored empty string. Unstored values do
not consume the budget. An export with only `store:false` data can carry
`"emptyHighlightStorage":true` when the source mapping allowed explicit highlighting. The replay
then returns matching documents with empty highlights without storing additional values.
Opening a catalog with either replay option requires an executable that understands it. Keep
a stopped backup if you need to roll back across that mapping change.
Previously indexed highlight projections may lack the evidence to tell an unstored occurrence
from a stored empty string. Reingest those documents to apply the corrected budget to them.

Numeric facets on a shared dotted path read both `int64` and `double` representations. For example,
`{"a.b":2}` and `{"a":{"b":3}}` both count in the range `[0,5)`, whichever spelling declares
the `numberFacet`. A document with values in different ranges counts once in each range. Bucket
boundaries retain their BSON precision even when only one representation was observed before
export. Exported number mappings carry
`"numericComparison":"bson"` when the source uses mixed numeric comparisons. This preserves bucket
boundaries, sort order and extrema on a static replay. Ordinary single-representation fields keep
their existing boundary arithmetic at every depth. Exports from earlier generations can specify
`"numericComparison":"legacyInt64"` or `"legacyDouble"` to preserve their sort policy and
single-column score lookup. See [Sorting mixed numbers on older indexes](#sorting-mixed-numbers-on-older-indexes)
for the pagination limitations of both policies.

If the source accepts an integer equality join but no eligible integers
were observed at an exported path, `mappings.emptyIntegerJoinPaths` records that empty domain.
An export can also include `mappings.roundedDoublePaths` when an unobserved BSON spelling
permitted integers in a double column. Each entry names the public `path` and, for an embedded query,
its `embeddedRoot`. Replay uses the original rounding for physical numeric queries and facet
boundaries. The exported field declarations still determine which BSON values are indexed.
An exported `numberFacet` can carry `facetComparison` to preserve the source's boundary
ordering, rounding and validation. Ordinary facets and boundary groups with a count metric
then accept the same edges and count the same documents as the source. Readers also honor
`mappings.exactDoubleFacetPaths` from exports that recorded a separate double-only check.
When the source facet read several columns at a dotted path and the exported spellings leave a
replay that would read one column with simple range arithmetic, `mappings.multiColumnFacetPaths`
records the path. Replay then encodes the boundaries for each column as the source did, so a
request that the source accepted also succeeds on the replay.
When a legacy facet survives at a dotted path and the only modern numeric spelling was
unobserved, `mappings.emptyNumericPaths` preserves its eligibility for scores and metrics.
For example, a numeric score uses its configured `undefined` value, `sum` over the empty
input returns zero, and `avg` returns null. A boundary group can still count real legacy
facet values. Future writes index only the spellings declared in the static mapping.
Replay requires a reader that understands this metadata. If an earlier static export omitted
the dynamic spelling, export again from the source index to recover its comparison behavior.
Forward and backward pagination tokens retain the numeric order of the issuing query. Restart
pagination when the server reports a token from an incompatible ordering. Older readers could
skip hits on a mixed-type sorted index. After upgrading, a token from such a page still resumes
after its encoded key. Start again from the first page to recover earlier skipped hits.

Storing scalar values under both spellings of a dotted path in one document, as in
`{"a.b":1,"a":{"b":10}}`, is not supported. When both values are numbers indexed in the same
representation, they share one lookup key. `equals`, `in` and `range` then match only the value
that comes first in the document, while facets, sorting and metrics read both values. Dates follow
the same rule with default settings. When the dynamic feature flag
`mongot.featureFlag.numericV2Semantics` is enabled, date lookups read every date in the document
and match either value. Numeric lookups keep the first-value rule under that flag. Use one
spelling per document, or put the values in an array under one spelling. A lookup matches every
element of that array. Spellings that index different numeric
representations keep separate lookup keys. Two required range filters can then match different
values in one document, while a single range with both bounds needs one value within the range.
On an int64 mapping that accepts doubles, a source value of `1.5` stores the key `1`. A lookup
for `1` matches it and a lookup for `1.5` misses it.

A `sum` or `avg` metric skips a document with multiple
numeric values at the metric path. Highlighting reads the stored string values for the requested
path or multi-field. These rules also apply after replaying an exported static mapping.

An empty BSON key is a valid field path. `GetIndexFieldStats` includes observed fields at that key,
and a request with `paths: [""]` selects it.

An exact-path export also preserves fields that matched `exists` or contained null even
when no typed value was indexed. For example, two valid vectors in one document can share a
dotted name while only one vector is searchable. A path observed solely through its presence
is exported as an empty static `document` mapping. This lets the reindexed document match
`exists` and null queries. Embedded-document roots with the same dotted name keep their own children.

Dynamic Search indexes and indexes with aliased embedded-document roots need exact BSON paths for
export. For segments written before those paths and field presence were recorded together,
export checks field metadata against explicit mappings and live observations from all partitions.
If those already cover every possible spelling, export succeeds. Otherwise it returns
`FAILED_PRECONDITION`. Rebuild the affected index from its source documents before retrying export.
Queries remain available during this compatibility check. Plain static Search indexes use the ordinary
field-metadata export. Export also returns `FAILED_PRECONDITION` if an older generation indexed
a token or autocomplete field with the index-wide analyzer because another mapping masked its
field-specific analyzer. Rebuild the affected index to export a static mapping with matching analysis.

The supported quantization settings are `none` (default), `scalar`, and `binary`.
The ordinary vector encoding and similarity rules apply. Dimensions range from 1 to 8192.
Binary quantization requires a multiple of eight in both dimension modes.

#### Sorting mixed numbers on older indexes

New indexes use exact BSON ordering by default when different spellings of a path store
both `int64` and `double` values. The default storage representation for `number` fields
is still `double`.

The writer uses exact comparisons for a mixed numeric index sort during flush and merge.
An upgrade leaves existing segments in place. Readers account for older physical ordering
when sorting hits and computing `first` and `last`. This can require scanning additional rows.
A reader that predates the fix can still skip hits on a mixed sort, even on an index whose
catalog version it accepts. Restart pagination if the server rejects an older token that
includes an incompatible internal sort key.

Check the `number` declarations for the path in `GetIndexMappings`. Older indexes and
replayed definitions can carry `"numericComparison":"legacyDouble"` or `"legacyInt64"`.
Both policies convert the integer to a double when comparing across types. For example,
the integer `9007199254740993` then ties with the double `9007199254740992.0`, even though
the two corresponding integers sort distinctly.

On such a mixed path, `GetMore` can repeat hits indefinitely and `searchAfter` or
`searchBefore` can skip or repeat rows, even with a unique tie-breaker. Distributing rows
across shards can also change the order and which documents win `first` and `last`.

To use exact ordering with an exported definition, set `"numericComparison":"bson"` on
every `number` declaration for the affected path. Keep each declaration's `representation`.
Create a new index, reingest the source documents and restart pagination from the first page.
Check any function scores, boosts and `min`/`max` results that use this path. BSON mode can
read both scalar columns for scoring and compares mixed numeric extrema exactly.

### Delete by query

`DocumentService.DeleteByQuery` streams matching IDs into bounded delete batches from one index. Its
write concern defaults to `VISIBLE`; the `INDEXED` default for Upsert/Delete does not change
DeleteByQuery completion. Supply
exactly one selector: `search_query_bson` containing a search operator, `vector_filter_bson`
containing a vector metadata filter, or `match_all: true`. Both `write` and `query` roles and an
index grant are required. Nested and namespaced vector indexes are currently unsupported.

Every successful request exhausts the matching roots in each pinned reader. There is no document
limit option or fixed total-match, total-ID-byte, or five-second scan limit. `max_matches` has
been removed; its protobuf field number and name are reserved. Older messages carrying that
retired field cannot limit deletion. Upgrade older servers that still impose selection caps.

Search and vector collectors use the existing bounded concurrent search executor when available,
with a serial fallback. The standalone launcher provisions that pool by default. Each collector
holds at most 100 IDs, further bounded by the configured batch document and byte limits, and
flushes at leaf completion. Native term deletes run once per nonempty partition batch through
normal ingestion leases and dirty tracking. Buffers and outstanding writes are bounded by active
collectors, independently of total matches. The final requested refresh/commit runs after all
workers and writes drain.

`dry_run` counts every matching root without retaining IDs or deleting documents. `processed_count`
counts applied source-ID operations, including concurrently removed IDs. Generation fences and
the existing write concerns are supported. The effective client/server RPC deadline still applies;
cancellation and scan/write failures return errors and may leave earlier batches deleted.

Ingestion continues during scanning and between batches. Each partition uses a pinned reader,
so the operation's own deletes do not skip later matches. Documents added after that reader was
pinned may survive; this is expected and does not require automatic rescanning or a zero-match
live query before success. Replacements of selected IDs can be deleted. An additional pass is
optional when callers want to select newer matches. See the
[design](standalone-delete-by-query-design.md) for predicate syntax and completion semantics.

### Join filters

Server 0.6.0 adds cross-index and self-join predicates to Search BSON. For example:

```json
{
  "compound": {
    "filter": [{"join": {
      "from": "accounts_search",
      "localField": "accountKey",
      "foreignField": "accountKey",
      "operator": {"equals": {"path": "region", "value": "Berlin"}}
    }}]
  }
}
```

The request's `index_id` selects the returned documents. `from` is an exact index name;
omit it for a self-join. Place the predicate in `compound.mustNot` for exclusion.
Both keys must have matching indexed types: string fields mapped as `token` with matching
normalizers, native `objectId` fields, or integer-only `number` fields. Server 0.9.0 supports
integer joins with `representation: "int64"`, `indexIntegers: true`, and `indexDoubles: false`
on both fields. BSON int32 and int64 compare by numeric value, without losing large integers.
Explicitly mapped `_id` fields are supported. Arrays match on any shared indexed key. Double and
decimal keys, nested joins, vector joins, and attaching foreign documents remain unsupported.

QUERY access is required to every participating index. Cursors retain their initial
membership and local reader snapshots; dropping a dependency or retiring its generation
invalidates them. A join fails with `RESOURCE_EXHAUSTED` if it exceeds its key, memory,
or work budgets. See the [join guide](join-design-guide.md) for mappings, full syntax,
limits, and token-length caveats; the guide also ships beside this file in the server archive.

### Completion and retries

- `INDEXED` (default): applies to the writer without waiting for refresh or durable commit.
- `VISIBLE`: applies the batch and refreshes the Lucene reader. Fresh searches see it.
- `COMMITTED`: commits to Lucene before returning. Visibility follows reader refresh.

Background commits run at `commitIntervalMillis`. Shutdown commits outstanding writes before
closing indexes. Uncommitted writes can be lost on a crash; replay them from your own source.
`VISIBLE` does not imply durability. Use `COMMITTED` for crash persistence.

Documents within a batch are ordered; concurrent batches can interleave. Batches are not atomic. A failure, deadline, or disconnect can leave a prefix applied.
Repeating a replacement/delete is idempotent in isolation, but there is no durable request ledger:
callers must order retries so an old retry cannot overwrite a newer update. Optional
`generation_id` fences writes against physical index replacement. Compatible schema changes keep
that identity and accept writes; explicit rebuilds and other generation replacements invalidate it.

### Mapping changes and index lifecycle

UpdateIndex requires the current `expected_revision`. Its default `AUTO` mode preserves content
for supported additions to static search mappings, new string multi fields, new custom analyzers,
and query-only `searchAnalyzer` changes. Existing field encodings and global indexing settings
must remain unchanged. Adding an explicit field under a dynamic mapping is currently a rebuild,
because it replaces the implicit mapping. Vector mapping changes and additions of embedded,
autocomplete, geo, or legacy facet representations also use the rebuild path in this release.

On a field mapped as both `token` and `string`, changing only the string's `searchAnalyzer`
preserves the token sort and indexed documents. Changing key priority, direction, missing-value
placement or the physical column used by a sort requires a rebuild. A full export can omit
a redundant `indexSortSourcePaths` selection when the same physical sort follows from the
mapping. Retrying that equivalent static definition keeps the index ID and revision.

A closed document under a dynamic ancestor can still share a public path with a literal dotted key.
For example, with `dynamic:true` at the root and `dynamic:false` on `doc`, adding `doc.x` as an
ordinary string preserves content. Adding `doc.x` as `number` with `representation:"int64"` requires
a rebuild because the literal `"doc.x"` already accepts numbers as doubles.

A compatible change keeps the same physical Lucene index, writer, files, and `generation_id`.
It increments the schema revision and publishes new ingestion and query configuration in place.
Existing cursors and foreign-join readers remain usable with their captured query configuration.
Preparation runs while writes continue. Publication briefly serializes against executing mutation
batches and their write-concern barriers; queued writes then use the new schema. It does not copy
index files or require temporary capacity for a second index.

A successful in-place response reports the new revision as `READY`. The update itself does not
refresh or commit pending document writes: their normal `INDEXED`, `VISIBLE`, and `COMMITTED`
guarantees still apply. If metadata publication is interrupted after durable acceptance, the
server resumes the accepted schema on the same physical index. Retry the identical definition
using the current desired revision, or restart; do not assume a lost response means rejection.
The durable catalog binding never authorizes recreating missing data as an empty index.

New fields are **not backfilled** into old documents, even when stored source contains them.
Upsert complete documents again to populate the new fields. Existing documents remain searchable
through their previously indexed fields.

Equivalent definitions are no-ops: revision, generation, content, and cursors stay unchanged.
Use the revision returned by the API instead of assuming it increments. An identical-definition
update no longer resets an index. Use `INDEX_UPDATE_MODE_REBUILD_EMPTY` for an explicit reset.

Set `update_mode` to `INDEX_UPDATE_MODE_REQUIRE_PRESERVE` to reject unsupported changes with
`FAILED_PRECONDITION` and leave the catalog untouched. `AUTO` retains the existing empty-rebuild
behavior for incompatible changes; reingest the desired content after that rebuild. A failure
while applying a compatible update never falls back to an empty rebuild. Concurrent requests
recheck `expected_revision` at publication, so only one update can claim a given revision.

A failed empty create or rebuild reports `FAILED` with the initialization error, even while an
older live generation remains searchable. An identical `AUTO` or `REQUIRE_PRESERVE` update of an
unfinished failed initialization returns `FAILED_PRECONDITION` with recovery instructions. After
repairing the underlying problem, restart to resume the same authorized generation, or explicitly
use `REBUILD_EMPTY` with the current desired revision to start a fresh empty generation. Drop is
also available. These paths do not restore empty-creation permission to a previously ready index.

Catalog version 4 records in-place schema bindings and explicit authorization to initialize a
new empty generation. Versions 1–3 are readable, including recovery of already accepted legacy
copy migrations; new compatible updates never start such migrations. Every partition must have a
durable commit before the index is ready. After readiness, missing commits fail the affected index instead of recreating it empty.
Legacy indexes without initialization records reopen only when all commits are valid; incomplete
legacy data requires restoration or an explicit rebuild. Older binaries cannot open a version-4
catalog. A catalog mutation can upgrade older metadata, so retain a stopped backup before upgrade.
Catalog version 5 identifies generations using scoped analyzers and type-set scoring, and
definitions that declare a vector type set or a static `bsonVectorOnly` field. New Search
generations use scoped analysis when they reference a named type set or multiple BSON paths map
to the same dotted field in a scope.
Reopening a generation or applying a content-preserving update retains its original analyzers
and scoring. A rebuild selects the current rules. Catalogs containing only ordinary definitions
and generation records can still be written as version 4 and reopened by a version-4 binary.
Catalog version 6 identifies generations with the new BSON path layout. Both source and target
generations of pending updates count toward the catalog version. To roll back a version-5 or
version-6 catalog, restore a compatible stopped backup on a separate volume. For a replicated index
that already skipped updates to a literal key such as `"a.0.b"` or a GeoJSON component such as
`loc.coordinates`, rebuild the affected index from MongoDB using native synchronization.
Restarting from the previous checkpoint cannot recover the skipped update. A standalone index
requires its own source corpus for a rebuild.
Catalog version 7 identifies generations that store separate facet columns for the BSON
spellings of a dotted path. Release 0.13.0 reads catalogs up to version 7. Catalog version 8
identifies definitions with numeric replay metadata: a `numberFacet` with `facetComparison`, or
a nonempty `mappings.emptyNumericPaths`, `mappings.multiColumnFacetPaths`,
`mappings.roundedDoublePaths` or `mappings.exactDoubleFacetPaths`. Release 0.13.0 refuses to
start with a version-8 catalog. `numericComparison` and `mappings.emptyIntegerJoinPaths` remain
readable at version 6. To roll back to 0.13.0 after creating such an index, restore a stopped
backup taken before it was created.

Catalog version 9 covers `indexSortSourcePaths` and `mappings.returnScopeSourcePaths`.
Native catalog create and update commands reject the replay options that require versions
8 or 9. Native catalogs have no minimum reader version check, and older readers can omit
an entire index from listings when they encounter an unknown option.

The minimum version includes initialization records and both sides of migrations and schema
updates. It can fall after the last reference is removed. Release 0.13.0 rejects version 9.
For a downgrade, use a compatible stopped backup. Removing the version number or a selection
can change the physical column that a sorted generation expects on reopen.

If `indexes.json` is missing and the journal still contains a live or staged locally owned
generation, startup stops before altering the journal or deleting index files. Restore the
matching stopped backup before restarting. A fresh directory and a journal containing only
retired local generations can still open.
Unreadable live or staged local journal entries stop startup before native quarantine cleanup can
delete local files, including when native quarantine is enabled. Restore compatible journal
metadata from the matching backup before restarting. See the
[design and recovery protocol](standalone-index-update-design.md) for compatibility rules and
failure handling.

DropIndex removes the definition and its Lucene data through the ordinary mongot lifecycle.
A later index with the same name receives a new ID and starts empty. Physical cleanup runs
asynchronously. Query cursors pin their reader snapshot; index drop invalidates those cursors.

`SearchMeta` accepts the unchanged `$searchMeta` stage body and returns count/facet metadata
without a public cursor. Its `index` option selects a name (default `default`); optional IDs fence
that selection. See the [metadata-only RPC guide](standalone-mongot-grpc-guide.md#metadata-only-search).

Search and VectorSearch execute ordinary BSON search expressions against `index_id`; use
GetMore for nonzero cursor IDs and KillCursor to release them early. Results contain IDs/scores
and optional configured Lucene stored source. There is no external document hydration.

### Query explain

`QueryService.Search` and `QueryService.VectorSearch` accept an `explain_verbosity` enum outside
`query_bson`. The default, `EXPLAIN_VERBOSITY_UNSPECIFIED`, disables explain. Supported levels are
`EXPLAIN_VERBOSITY_QUERY_PLANNER`, `EXPLAIN_VERBOSITY_EXECUTION_STATS`, and
`EXPLAIN_VERBOSITY_ALL_PLANS_EXECUTION`; unknown values return `INVALID_ARGUMENT`.

Explained responses add `explain_bson`, a complete BSON document in the upstream Lucene explain
format. Planner requests return an empty `results` array and no live cursor. Execution levels
return normal result batches and cumulative explain snapshots, including on `GetMore`. They
measure the work performed so far; the server does not automatically drain the cursor. Use the
final response for complete execution statistics. Tracing is opt-in and adds profiling overhead.
Planner requests can still perform preparation, join key collection, and metadata/count work.

The fork-specific `luceneQuery` section shows the compiled query after analysis (`analyzed`) and
after Lucene rewrite (`rewritten`) at every verbosity. It accompanies the structured `query` tree
and is emitted per local partition when applicable. Identical rendering pairs are deduplicated
across batches; multiple pairs are represented as an array. See the client guide for retention
and rendering details. This additive section uses the shared engine and is also available in
MongoDB-backed explain.

Inline joins also add `joins.preparation` at the top level and `joins.execution` per local
partition (or at the top level for a single partition). Preparation identifies each foreign index
and equality domain and reports keys, admission estimates and limits. Execution verbosity adds
phase timings, sampled local cost estimates, probe work, and strategy/fallback counters that
accumulate across `GetMore` batches. Foreign scorer trees remain separate from the local `query`
and collector statistics. See [join explain](join-design-guide.md#join-explain) for field meanings.

The ordinary query role and per-index grants apply, including every foreign index in a join.
Existing generation fences, reader snapshots, cursor ownership, idle expiration, cancellation,
and dependency invalidation also apply. Explain state is restored on each batch and released with
the cursor. Oversized explain output returns `RESOURCE_EXHAUSTED`; output is not silently truncated.
This uses the shared explain and cursor machinery without changing the MongoDB-backed command
path. It returns diagnostics in the RPC response and does not configure external trace export.

Build matching server/client bindings for these added fields. See the
[client examples](../clients/README.md#explain-and-trace-queries) for Python, Java, TypeScript,
and Rust usage and the available output sections.

## Persistence and upgrades

Persistent state consists of Lucene directories, `indexes.json` containing index definitions,
the existing mongot configuration journal/feature flags, and a directory lock. No application
source documents or mutation payloads are written outside Lucene. Only one process may own a
data directory. Copy the full directory while stopped for backups.

The push-only API and state layout are incompatible with collection-backed 0.2.x releases.
Use a new data directory, recreate index definitions, and reingest from your source. Startup
rejects a legacy document-store directory. It does not migrate or delete legacy data.
Release 0.5.0 uses this push-only API. Use matching server and client packages;
0.2.x images and clients implement the older protocol.

MongoDB synonym sources, views, automatic embedding and custom vector engines are unsupported.
Text indexes, explicit client-provided vectors, partitions, analyzers, sort, and configured
Lucene stored source use the existing mongot implementation.
