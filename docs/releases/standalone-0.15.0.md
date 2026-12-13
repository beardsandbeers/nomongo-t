# NoMongo-T 0.15.0

A computed field can now branch on an indexed string. With `country` mapped as a
`token`, the following expression assigns a higher priority to documents that match
`US`. It works even when `storedSource` is disabled.

```javascript
{
  computedFields: {
    priority: { $cond: [{ $eq: ["$country", "US"] }, 1, 0] }
  },
  range: { path: "priority", gte: 0 },
  sort: { priority: -1 }
}
```

The comparison follows the same normalizer as Search `equals`. Any matching array
element satisfies `$eq`. A missing field, null, or an empty array makes `$eq` false
and `$ne` true. The field and literal can appear in either order. Other BSON inputs
still require stored source coverage. See the [computed fields guide](../computed-search-fields.md#branch-on-an-indexed-string).

## Install

- Run `docker pull mybyte/nomongo-t:0.15.0` for the standalone server.
- Run `docker pull mybyte/nomongo-t:community-0.15.0` for the MongoDB Community Search container replacement.
- Install Python with `python3 -m pip install mongot-standalone-client==0.15.0`.
- Install Rust with `cargo add mongot-standalone-client@0.15.0`.
- Download the Java ZIP and TypeScript package from the [release page](https://github.com/beardsandbeers/nomongo-t/releases/tag/standalone-v0.15.0).

The Docker images and bundled server target Linux amd64. All four clients pass the
expressions through as BSON. The gRPC schema is unchanged.

## Upgrade and rollback

Wait until **every serving Search node runs 0.15.0 or later** before sending string
comparisons in computed fields. During a rolling upgrade from 0.14.0, numeric computed
fields keep working, but a node on 0.14.0 can reject the new syntax. Existing token
indexes can serve these queries without a rebuild.

Before upgrading a standalone server, stop it and back up the data directory. Remove
the new expressions from queries before rolling back to 0.14.0. If you plan to return
to an earlier version, review the [catalog compatibility limits](standalone-0.14.0.md#upgrade-and-rollback).
