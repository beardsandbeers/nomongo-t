# NoMongo-T 0.14.0

NoMongo-T 0.14.0 adds query-scoped computed fields to Search and SearchMeta. Declare
`computedFields` to calculate values from `storedSource`, then use them in filters and sorts
without rebuilding the index when the formula changes. Arithmetic, date arithmetic,
comparisons, conditions, and null fallbacks are supported. See the
[computed fields guide](../computed-search-fields.md) for examples and limits.

This release also adds raw BSON mapping export and fixes numeric sorting, facets, pagination,
static mapping replay, and catalog recovery. All four clients support BSON export and reject
an empty response from older servers that ignore the requested format. See the
[mapping export guide](../../clients/README.md#export-a-dynamic-mapping).

## Install

- Standalone Docker image: `mybyte/nomongo-t:0.14.0`.
- Official-container replacement: `mybyte/nomongo-t:community-0.14.0`.
- Python: `python3 -m pip install mongot-standalone-client==0.14.0`.
- Rust: `cargo add mongot-standalone-client@0.14.0`.
- Java and TypeScript: install the packages from the
  [release downloads](https://github.com/beardsandbeers/nomongo-t/releases/tag/standalone-v0.14.0).

The Docker images and bundled server target Linux amd64. Downloads include all four clients,
the protobuf schema, SHA-256 checksums, and verification reports. Install matching client and
server versions.

## Upgrade and rollback

Wait until every serving Search node supports computed fields before using the syntax.
Computed expressions read stored inputs; an indexed field alone does not provide its BSON
value. Adding missing stored inputs requires reingesting the affected documents.

Stop the server and back up the complete data directory before upgrading. Existing compatible
indexes and schema transitions are preserved. A rebuild remains necessary to restore physical
ordering that was already lost in an older index or rewritten catalog; upgrading cannot recover
the original definition or documents. Restart queries whose pagination tokens are incompatible.

Standalone catalogs containing numeric replay metadata require catalog version 8; explicit
sort or return-scope source selections require version 9. Release 0.13.0 refuses these catalogs.
For rollback after writing such metadata, restore the pre-upgrade backup with the older server.
Do not edit catalog version numbers to bypass the reader checks. Native create and update
continue to reject these replay options until all consuming readers can safely read them.
See the [compatibility details](../computed-search-fields-repair-plan.md#compatibility-decisions).
