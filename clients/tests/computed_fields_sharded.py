"""Check computed Search fields through mongos on a disposable two-shard test cluster."""

import argparse
from datetime import datetime
from time import monotonic, sleep
from uuid import uuid4

from bson import Int64, MinKey
from pymongo import MongoClient
from pymongo.errors import OperationFailure
from search_aggregation_sharded import check_aggregation_merge
from search_alias_facets import check_alias_facets
from search_numeric_membership import check_numeric_membership


def check_drill_sideways(collection):
    selections = [
        {"equals": {"path": "reserved", "value": value, "doesNotAffect": "slots"}}
        for value in (1, 2)
    ]
    gate = {"range": {"path": "rank", "gte": 0}}
    stage = {
        "index": "pickup",
        "computedFields": {"rank": {"$subtract": [5, "$reserved"]}},
        "sort": {"rank": -1, "_id": 1},
        "count": {"type": "total"},
        "facet": {
            "operator": {"compound": {"filter": [*selections, gate]}},
            "facets": {
                "slots": {"type": "number", "path": "reserved", "boundaries": [1, 2, 3, 5]},
                "priorities": {"type": "number", "path": "priority", "boundaries": [0, 10]},
            },
        },
    }
    meta = next(collection.aggregate([{"$searchMeta": stage}]))
    assert meta["count"]["total"] == 2, meta
    assert [b["count"] for b in meta["facet"]["slots"]["buckets"]] == [1, 1, 2], meta
    assert [b["count"] for b in meta["facet"]["priorities"]["buckets"]] == [2], meta
    projection = {"$project": {"token": {"$meta": "searchSequenceToken"}}}
    hits = list(collection.aggregate([{"$search": stage}, projection], batchSize=1))
    assert [row["_id"] for row in hits] == [-1, 2], hits
    for option, anchor, expected in (("searchAfter", 0, [2]), ("searchBefore", 1, [-1])):
        page = list(collection.aggregate([{"$search": {**stage, option: hits[anchor]["token"]}}]))
        assert [row["_id"] for row in page] == expected, page

    # A same-path exclusion is still required for hits and for the unrelated facet.
    negative = {
        "compound": {
            "mustNot": [{"equals": {"path": "reserved", "value": 1}}],
            "doesNotAffect": "slots",
        }
    }
    for path in ("reserved", "copy"):
        gate = {"range": {"path": path, "gte": 0}}
        query = {
            "index": "pickup",
            "count": {"type": "total"},
            "facet": {
                "operator": {"compound": {"filter": [gate, selections[1], negative]}},
                "facets": stage["facet"]["facets"],
            },
        }
        if path == "copy":
            query["computedFields"] = {"copy": "$reserved"}
        hits = list(collection.aggregate([{"$search": query}], batchSize=1))
        assert [row["_id"] for row in hits] == [2], (path, hits)
        meta = next(collection.aggregate([{"$searchMeta": query}]))
        assert meta["count"]["total"] == 1, (path, meta)
        assert [b["count"] for b in meta["facet"]["priorities"]["buckets"]] == [1], (path, meta)
        if path == "copy":
            assert [b["count"] for b in meta["facet"]["slots"]["buckets"]] == [1, 1, 2], meta

    for child in (False, True):
        check_scored_selections(collection, child)


def check_scored_selections(collection, child):
    prefix = "items." if child else ""
    reserved, rank, label = (prefix + field for field in ("reserved", "rank", "label"))
    gate = {"range": {"path": rank, "gte": 0}}
    stage = {
        "index": "pickup",
        "computedFields": {rank: {"$subtract": [5, "$" + reserved]}},
        "count": {"type": "total"},
        "sort": {rank: -1},
    }
    if child:
        stage.update(returnScope={"path": "items"}, returnStoredSource=True)

    # Both scored hits live on the negative shard. The positive shard still supplies
    # documents to the exempt facet. The same-path alias only counts the two hits.
    def selected(value, name, **options):
        return {"equals": {"path": reserved, "value": value, "doesNotAffect": name, **options}}

    def metadata(query):
        return next(collection.aggregate([{"$searchMeta": query}]))

    fields = {
        "slots": {"type": "number", "path": reserved, "boundaries": [1, 2, 3, 5]},
        "priorities": {"type": "number", "path": prefix + "priority", "boundaries": [0, 10]},
    }
    with_alias = {**fields, "selectedSlots": fields["slots"]}
    text = {"text": {"path": label, "query": "pickup", "score": {"constant": {"value": 3}}}}
    score = {"constant": {"value": 7}}
    compound = {
        "filter": [{"compound": {"filter": [selected(1, "slots")], "doesNotAffect": []}}, gate],
        "must": [selected(3, "slots", score=score)],
        "should": [text],
    }
    options = {**stage, "highlight": {"path": label}, "scoreDetails": True}
    scored = {**options, "facet": {"operator": {"compound": compound}, "facets": with_alias}}
    explicit = {
        **options,
        "facet": {
            "operator": {
                "compound": {
                    "filter": [gate],
                    "must": [
                        {
                            "compound": {
                                "minimumShouldMatch": 1,
                                "should": [
                                    {
                                        "compound": {
                                            "filter": [{"equals": {"path": reserved, "value": 1}}]
                                        }
                                    },
                                    {"equals": {"path": reserved, "value": 3, "score": score}},
                                ],
                            }
                        }
                    ],
                    "should": [text],
                }
            },
            "facets": with_alias,
        },
    }
    project = {
        "$project": {
            "reserved": 1,
            "score": {"$meta": "searchScore"},
            "details": {"$meta": "searchScoreDetails"},
            "highlights": {"$meta": "searchHighlights"},
            "token": {"$meta": "searchSequenceToken"},
            "metadata": "$$SEARCH_META",
        }
    }

    def rows(query):
        return list(collection.aggregate([{"$search": query}, project], batchSize=1))

    actual = rows(scored)
    expected = rows(explicit)
    assert [(row["reserved"], row["score"]) for row in actual] == [(1, 3), (3, 7)], actual
    for hit, control in zip(actual, expected, strict=True):
        assert (hit["reserved"], hit["score"], hit["details"], hit["highlights"]) == (
            control["reserved"],
            control["score"],
            control["details"],
            control["highlights"],
        ), (hit, control)
        assert hit["details"]["value"] == hit["score"], hit
    assert actual[0]["highlights"] and not actual[1]["highlights"], actual

    meta = metadata(scored)
    assert all(r["metadata"] == meta for r in actual), (actual, meta)
    assert meta["count"]["total"] == 2, meta
    assert [b["count"] for b in meta["facet"]["slots"]["buckets"]] == [1, 1, 2], meta
    assert meta["facet"]["selectedSlots"] == expected[0]["metadata"]["facet"]["slots"], meta
    assert meta["facet"]["priorities"] == expected[0]["metadata"]["facet"]["priorities"], meta
    for query, hits in ((scored, actual), (explicit, expected)):
        for option, anchor, neighbor in (("searchAfter", 0, 1), ("searchBefore", 1, 0)):
            page = rows({**query, option: hits[anchor]["token"]})
            assert [r["reserved"] for r in page] == [hits[neighbor]["reserved"]], page
            assert page[0]["details"] == hits[neighbor]["details"], page
            assert page[0]["highlights"] == hits[neighbor]["highlights"], page

    # These required conditions select different named dimensions on the same path.
    # Each facet removes only its own condition, even though no hit survives both.
    independent = {
        **stage,
        "facet": {
            "operator": {
                "compound": {"filter": [selected(1, "slots"), selected(2, "selectedSlots"), gate]}
            },
            "facets": with_alias,
        },
    }
    assert rows(independent) == []
    meta = metadata(independent)
    assert meta["count"]["total"] == 0, meta
    for name, bucket in (("slots", 2), ("selectedSlots", 1)):
        assert [(b["_id"], b["count"]) for b in meta["facet"][name]["buckets"] if b["count"]] == [
            (bucket, 1)
        ], meta
    assert not any(b["count"] for b in meta["facet"]["priorities"]["buckets"]), meta


def check_binary_shard_sort(collection):
    """Compare every continuation with its full page, including ties on different shards."""
    values = {-3: "10", -2: "2", -1: "A", 1: "2", 2: "10", 3: "a"}
    collection.insert_many([{"_id": i, "term": term} for i, term in values.items()])
    number = {"type": "number", "representation": "int64"}
    index = "tokenOrder"
    collection.database.command(
        {
            "createSearchIndexes": collection.name,
            "indexes": [
                {
                    "name": index,
                    "definition": {
                        "numPartitions": 2,
                        "mappings": {
                            "dynamic": False,
                            "fields": {
                                "_id": number,
                                "term": {"type": "token", "normalizer": "none"},
                            },
                        },
                    },
                }
            ],
        }
    )
    base = {"index": index, "exists": {"path": "term"}}
    deadline = monotonic() + 120
    while monotonic() < deadline:
        try:
            if len(list(collection.aggregate([{"$search": base}]))) == len(values):
                break
        except OperationFailure as exc:
            if not any(s in str(exc) for s in ("UNKNOWN", "INITIAL_SYNC", "NOT_STARTED")):
                raise
        sleep(0.5)
    else:
        raise TimeoutError("tokenOrder did not become queryable")

    def hits(stage, collation, **anchor):
        project = {
            "token": {"$meta": "searchSequenceToken"},
            "matchesLowerA": {"$eq": ["$term", "a"]},
        }
        if stage.get("scoreDetails"):
            project["score"] = {"$meta": "searchScore"}
            project["details"] = {"$meta": "searchScoreDetails"}
        return list(
            collection.aggregate(
                [{"$search": {**stage, **anchor}}, {"$project": project}],
                collation=collation,
                batchSize=1,
            )
        )

    # Aggregation $eq follows the requested collation. The indexed condition must
    # keep the exact token normalizer, including when evaluated through an alias.
    scored = {
        "index": index,
        "computedFields": {
            "exact": {"$eq": ["$term", "a"]},
            "bonus": {"$cond": ["$exact", 1, 0]},
        },
        "compound": {
            "must": [{"exists": {"path": "term"}}],
            "should": [
                {"equals": {"path": "bonus", "value": 1, "score": {"constant": {"value": 5}}}}
            ],
        },
        "scoreDetails": True,
    }

    for collation in (
        {"locale": "simple"},
        {"locale": "en", "strength": 1, "numericOrdering": True},
    ):
        for direction in (1, -1):
            sort = {"term": direction, "_id": direction}
            expected = sorted(values, key=lambda i: (values[i], i), reverse=direction < 0)
            for stage in (
                {**base, "sort": sort},
                {
                    "index": index,
                    "computedFields": {"gate": 1},
                    "equals": {"path": "gate", "value": 1},
                    "sort": sort,
                },
                {**base, "computedFields": {"gate": 1}, "sort": {"gate": 1, **sort}},
                {**scored, "sort": sort},
            ):
                full = hits(stage, collation)
                assert [row["_id"] for row in full] == expected, (stage, collation, full)
                lower = {3} if collation["locale"] == "simple" else {-1, 3}
                assert {r["_id"] for r in full if r["matchesLowerA"]} == lower
                details = {}
                if stage.get("scoreDetails"):
                    for hit in full:
                        score = 6 if values[hit["_id"]] == "a" else 1
                        assert hit["score"] == hit["details"]["value"] == score, hit
                        details[hit["_id"]] = hit["details"]
                for pos, row in enumerate(full):
                    for key, neighbors in (
                        ("searchAfter", expected[pos + 1 :]),
                        ("searchBefore", expected[:pos][::-1]),
                    ):
                        continuation = hits(stage, collation, **{key: row["token"]})
                        assert [r["_id"] for r in continuation] == neighbors, (
                            collation,
                            stage,
                            key,
                            row["_id"],
                            continuation,
                        )
                        if details:
                            for hit in continuation:
                                assert hit["details"] == details[hit["_id"]], hit
                                assert hit["score"] == hit["details"]["value"], hit


def check(collection, mixed_version=False, legacy_shard_sort=False, drill_sideways=False):
    """The collection has one chunk on each shard, split on a numeric _id at zero."""
    docs = [
        {
            "_id": i,
            "reserved": n,
            "priority": 9,
            "picked": datetime(2026, 1, n),
            "label": "pickup" if n == 1 else "delivery",
        }
        for i, n in [(-2, 3), (-1, 1), (1, 4), (2, 2)]
    ]
    # This user field has the same spelling as the physical sort's internal companion.
    # The negative shard must send a boolean winner from a mixed numeric/boolean column.
    user_key = "$meta/nullness/reserved"
    if not mixed_version:
        docs[0][user_key] = False
        docs[1][user_key] = 2.5
        docs[2][user_key] = -1.0
    if drill_sideways:
        # Both selected siblings have the same parent. The other shard contributes only buckets.
        for doc, values in zip(docs, ([], [1, 3], [4], [2]), strict=True):
            doc["items"] = [
                {"reserved": n, "priority": 9, "label": "pickup" if n == 1 else "delivery"}
                for n in values
            ]
    collection.insert_many(docs)
    number = {"type": "number", "representation": "int64"}
    definition = {
        "sort": {"reserved": 1},
        "storedSource": True,
        "mappings": {
            "dynamic": False,
            "fields": {
                **dict.fromkeys(["_id", "reserved", "priority"], number),
                "picked": {"type": "date"},
                "label": [{"type": "string"}, {"type": "token", "normalizer": "none"}],
            },
        },
    }
    if not mixed_version:
        definition["mappings"]["fields"][user_key] = [{"type": "number"}, {"type": "boolean"}]
    if drill_sideways:
        definition["mappings"]["fields"]["items"] = {
            "type": "embeddedDocuments",
            "storedSource": True,
            "fields": {"reserved": number, "priority": number, "label": {"type": "string"}},
        }
    collection.database.command(
        {
            "createSearchIndexes": collection.name,
            "indexes": [{"name": "pickup", "definition": definition}],
        }
    )

    def rows(stage, *tail):
        return list(collection.aggregate([{"$search": {"index": "pickup", **stage}}, *tail]))

    native = {"exists": {"path": "reserved"}, "sort": {"reserved": 1, "_id": 1}}
    deadline = monotonic() + 120
    while True:
        try:
            if sorted(r["_id"] for r in rows({"exists": {"path": "reserved"}})) == [-2, -1, 1, 2]:
                break
        except OperationFailure as exc:
            # Shards register the new index independently before entering initial sync.
            message = exc.details.get("errmsg", "")
            if not any(
                f"while in state {state}" in message
                for state in ("UNKNOWN", "NOT_STARTED", "INITIAL_SYNC")
            ):
                raise
        if monotonic() >= deadline:
            raise TimeoutError("pickup index did not become queryable on both shards")
        sleep(0.5)

    if mixed_version and not legacy_shard_sort:
        try:
            rows(native)
        except OperationFailure as exc:
            assert "protocolVersion 1" in str(exc), exc
        else:
            raise AssertionError("an old shard must reject the binary sort protocol")
    else:
        assert [r["_id"] for r in rows(native)] == [-1, 2, -2, 1]

        # MongoDB exposes the router comparison key via $meta. Simple collation makes the
        # protocol-v1 component a literal string; protocol v2 carries the term in a field name.
        by_label = {"exists": {"path": "reserved"}, "sort": {"label": 1, "_id": 1}}
        metadata = rows(by_label, {"$project": {"label": 1, "key": {"$meta": "sortKey"}}})
        assert [r["_id"] for r in metadata] == [-2, 1, 2, -1], metadata
        for row in metadata:
            term = row["label"]
            assert row["key"] == [term if legacy_shard_sort else {term: True}, row["_id"]], row

    virtual = {
        "computedFields": {"priority": {"$subtract": [5, "$reserved"]}},
        "range": {"path": "priority", "gte": 2},
        "sort": {"priority": 1, "_id": 1},
    }
    # All public names must survive the router as literal keys. The string default sorts after
    # every date, including when its text parses as a number.
    dates = [datetime(2026, 1, day) for day in (1, 2, 3)]
    date_facet = {"type": "date", "path": "picked", "boundaries": dates, "default": "0"}
    names = ("count", "f0", "$price", "sales.date")
    expected_buckets = [
        {"_id": dates[0], "count": 1},
        {"_id": dates[1], "count": 1},
        {"_id": "0", "count": 2},
    ]
    controls = [({}, {"exists": {"path": "reserved"}})]
    if not mixed_version:
        controls.append(({"computedFields": {"gate": 1}}, {"equals": {"path": "gate", "value": 1}}))
    for options, operator in controls:
        stage = {
            "index": "pickup",
            **options,
            "count": {"type": "total"},
            "facet": {"operator": operator, "facets": dict.fromkeys(names, date_facet)},
        }
        assert list(collection.aggregate([{"$searchMeta": stage}])) == [
            {
                "count": {"total": 4},
                "facet": {name: {"buckets": expected_buckets} for name in names},
            }
        ]

    if mixed_version:
        try:
            rows({k: v for k, v in virtual.items() if k != "sort"})
        except OperationFailure as exc:
            assert "computedFields" in str(exc), exc
            return
        raise AssertionError("a shard that lacks computed fields must reject the request")

    meta = {k: v for k, v in virtual.items() if k != "sort"}
    try:
        rows({**meta, "sortBetaV1": {"priority": 1}})
    except OperationFailure as exc:
        assert "sortBetaV1" in str(exc) and "priority" in str(exc), exc
    else:
        raise AssertionError("a virtual shard sort key requires ordinary sort")

    assert [r["_id"] for r in rows(virtual)] == [-2, 2, -1]
    counts = list(
        collection.aggregate(
            [{"$searchMeta": {"index": "pickup", **meta, "count": {"type": "total"}}}]
        )
    )
    assert counts[0]["count"]["total"] == 3, counts

    # The metadata-only collector builds both the requested sort and its inverse. Each shard
    # sends a partial winner to the router, including the computed BSON sort key.
    metric = {
        "operator": {"exists": {"path": "reserved"}},
        "facets": {
            "slots": {
                "type": "number",
                "path": "reserved",
                "boundaries": [0, 10],
                "aggregations": {
                    "firstSlot": {"type": "first", "path": "reserved"},
                    "lastSlot": {"type": "last", "path": "reserved"},
                },
            }
        },
    }

    def endpoints(**options):
        return list(
            collection.aggregate([{"$searchMeta": {"index": "pickup", "facet": metric, **options}}])
        )

    for order in ({user_key: 1}, {user_key: 1, "reserved": 1}):
        hits = rows(
            {**native, "sort": order},
            {"$project": {"reserved": 1, "key": {"$meta": "sortKey"}}},
        )
        assert [row["_id"] for row in hits] == [2, 1, -1, -2], hits
        for row, value in zip(hits, [MinKey(), -1.0, 2.5, False], strict=True):
            expected = [value] if len(order) == 1 else [value, row["reserved"]]
            assert row["key"] == expected, row
        bucket = endpoints(sort=order)[0]["facet"]["slots"]["buckets"][0]
        assert (bucket["firstSlot"], bucket["lastSlot"]) == (2, 3), bucket

    expected_metrics = endpoints(sort={"reserved": -1})
    assert endpoints(sort={"reserved": 1}) != expected_metrics
    assert (
        endpoints(computedFields=virtual["computedFields"], sort={"priority": 1})
        == expected_metrics
    )

    token = {"$project": {"t": {"$meta": "searchSequenceToken"}}}
    # The hit page is reversed by the token. Each shard and the router must still choose
    # bucket winners using the original declaration, even when only metadata is requested.
    metric_sort = {"priority": 1, "_id": 1}
    options = {"computedFields": virtual["computedFields"], "sort": metric_sort}
    last_hit = rows({**options, "exists": {"path": "reserved"}}, token)[-1]
    expected_backward = endpoints(**options)
    assert endpoints(**options, searchBefore=last_hit["t"]) == expected_backward

    # The router counts all hits, while each shard evaluates sort keys only inside the bucket.
    band = {**metric["facets"]["slots"], "boundaries": [2, 4]}
    scoped_metric = {**metric, "facets": {"slots": band}}
    result = endpoints(
        facet=scoped_metric,
        computedFields={"priority": {"$divide": [1, {"$subtract": ["$reserved", 1]}]}},
        sort={"priority": 1},
        count={"type": "total"},
    )[0]
    assert result["count"]["total"] == 4, result
    bucket = result["facet"]["slots"]["buckets"][0]
    assert (bucket["firstSlot"], bucket["lastSlot"]) == (3, 2), bucket

    indexed = {**native, "sort": {"reserved": 1}}
    assert rows(indexed, token) == rows({**indexed, "computedFields": {"unused": 1}}, token)
    key = {
        "$cond": [
            {"$eq": ["$reserved", 1]},
            float(2**53),
            {
                "$cond": [
                    {"$eq": ["$reserved", 2]},
                    Int64(2**53 + 1),
                    Int64(2**53 + 2),
                ]
            },
        ]
    }
    order = {"sortKey": 1, "_id": 1}
    expected = [
        r["_id"] for r in collection.aggregate([{"$set": {"sortKey": key}}, {"$sort": order}])
    ]
    stage = {**native, "computedFields": {"sortKey": key}, "sort": order}
    assert [r["_id"] for r in rows(stage)] == expected
    page = rows(stage, {"$limit": 1}, token)[0]
    assert page["_id"] == expected[0]
    for next_id in expected[1:]:
        page = rows({**stage, "searchAfter": page["t"]}, {"$limit": 1}, token)[0]
        assert page["_id"] == next_id
    assert rows({**stage, "searchAfter": page["t"]}, {"$limit": 1}) == []
    assert rows({**stage, "searchBefore": page["t"]}, {"$limit": 1})[0]["_id"] == expected[-2]


def main(uri, mixed_version, drill_sideways=False, legacy_shard_sort=False):
    with MongoClient(uri) as client:
        shards = [s["_id"] for s in client.admin.command("listShards")["shards"]]
        if len(shards) < 2:
            raise ValueError("two data shards are required")
        db = client["computed_fields_test_" + uuid4().hex]
        coll = db.pickups
        try:
            client.admin.command("enableSharding", db.name, primaryShard=shards[0])
            client.admin.command("shardCollection", coll.full_name, key={"_id": 1})
            client.admin.command("split", coll.full_name, middle={"_id": 0})
            client.admin.command("moveChunk", coll.full_name, find={"_id": 1}, to=shards[1])
            check(
                coll,
                mixed_version,
                legacy_shard_sort=legacy_shard_sort,
                drill_sideways=drill_sideways and not mixed_version,
            )
            if not mixed_version:
                metrics = db.aggregation
                client.admin.command("shardCollection", metrics.full_name, key={"_id": 1})
                client.admin.command("split", metrics.full_name, middle={"_id": 0})
                client.admin.command("moveChunk", metrics.full_name, find={"_id": 1}, to=shards[1])
                check_aggregation_merge(metrics)
                numeric = db.numeric
                client.admin.command("shardCollection", numeric.full_name, key={"_id": 1})
                client.admin.command("split", numeric.full_name, middle={"_id": 0})
                client.admin.command("moveChunk", numeric.full_name, find={"_id": 1}, to=shards[1])
                check_numeric_membership(numeric)
                aliases = db.aliasFacets
                client.admin.command("shardCollection", aliases.full_name, key={"_id": 1})
                client.admin.command("split", aliases.full_name, middle={"_id": 0})
                client.admin.command("moveChunk", aliases.full_name, find={"_id": 1}, to=shards[1])
                check_alias_facets(aliases)
                check_alias_facets(db.aliasFacetsLocal)
            if not legacy_shard_sort and not mixed_version:
                paged = db.pagedShards
                client.admin.command("shardCollection", paged.full_name, key={"_id": 1})
                client.admin.command("split", paged.full_name, middle={"_id": 0})
                client.admin.command("moveChunk", paged.full_name, find={"_id": 1}, to=shards[1])
                check_binary_shard_sort(paged)
                check_binary_shard_sort(db.pagedLocal)
            if drill_sideways and not mixed_version:
                check_drill_sideways(coll)
        finally:
            client.drop_database(db)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--uri", required=True, help="URI for a test mongos with Search on both shards"
    )
    parser.add_argument(
        "--mixed-version", action="store_true", help="Expect a shard to reject declarations"
    )
    parser.add_argument(
        "--drill-sideways",
        action="store_true",
        help="Exercise computed multi-select on a drill-sideways-enabled cluster",
    )
    parser.add_argument(
        "--legacy-shard-sort",
        action="store_true",
        help="Expect the planner to request protocol v1 during a rolling upgrade",
    )
    args = parser.parse_args()
    main(args.uri, args.mixed_version, args.drill_sideways, args.legacy_shard_sort)
