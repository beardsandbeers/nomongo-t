"""Regression cases for Search aggregation's shard rows and MongoDB merge pipeline."""

from datetime import datetime
from time import monotonic, sleep

from bson import Int64
from pymongo.errors import OperationFailure


def check_aggregation_merge(collection):
    """Use a collection split at _id=0 so each root bucket spans both shards."""
    day = datetime(2026, 1, 1)
    amounts = {-3: (1 << 53) + 1, 1: -(1 << 53), 2: (1 << 63) - 1}
    collection.insert_many(
        [
            {
                "_id": i,
                "group": group,
                "tags": tags,
                "rank": rank,
                "day": day,
                "amount": Int64(amounts.get(i, 0)),
                **({"label": rank} if i > 0 else {}),
            }
            for i, group, tags, rank in [
                (-3, "A", ["", "x", "y"], "10"),
                (1, "A", ["x", "y"], "2"),
                (-2, "a", [], "a"),
                (2, "a", [""], "B"),
                (3, "a", [], "c"),
                (-1, "B", ["z"], "c"),
            ]
        ]
    )
    number = {"type": "number", "representation": "int64"}
    token = {"type": "token", "normalizer": "none"}
    for partitions in (1, 2):
        index = f"merge{partitions}"
        collection.database.command(
            {
                "createSearchIndexes": collection.name,
                "indexes": [
                    {
                        "name": index,
                        "definition": {
                            "numPartitions": partitions,
                            "storedSource": True,
                            "mappings": {
                                "dynamic": False,
                                "fields": {
                                    "_id": number,
                                    "group": token,
                                    "tags": token,
                                    "rank": token,
                                    "label": token,
                                    **{f"tie{i}": number for i in range(32)},
                                    "amount": number,
                                    "day": {"type": "date"},
                                },
                            },
                        },
                    }
                ],
            }
        )
        deadline = monotonic() + 120
        while monotonic() < deadline:
            try:
                if (
                    len(
                        list(
                            collection.aggregate(
                                [
                                    {
                                        "$search": {
                                            "index": index,
                                            "exists": {"path": "_id"},
                                        }
                                    }
                                ]
                            )
                        )
                    )
                    == 6
                ):
                    break
            except OperationFailure as exc:
                if not any(s in str(exc) for s in ("UNKNOWN", "INITIAL_SYNC", "NOT_STARTED")):
                    raise
            sleep(0.5)
        else:
            raise TimeoutError(f"{index} did not become queryable")

        def query(facets, collation=None, *, index=index, **options):
            stage = {
                "index": index,
                "count": {"type": "total"},
                **options,
                "facet": {"facets": facets},
            }
            (result,) = collection.aggregate(
                [{"$searchMeta": stage}], **({"collation": collation} if collation else {})
            )
            assert result["count"]["total"] == 6, result
            return result["facet"]

        # Only the final key distinguishes documents. The middle bucket spans both shards
        # and its first document has no label. The last bucket lies wholly on one shard.
        by_id = {
            "type": "number",
            "path": "_id",
            "boundaries": [-5, -4, 2, 4],
            "aggregations": {
                "head": {"type": "first", "path": "label"},
                "tail": {"type": "last", "path": "label"},
            },
        }
        for width in (31, 32):
            for direction in (1, -1):
                order = {f"tie{i}": -direction if i % 2 else direction for i in range(width - 1)}
                order["_id"] = direction
                buckets = query({"byId": by_id}, sort=order)["byId"]["buckets"]
                winners = [(bucket["_id"], bucket["head"], bucket["tail"]) for bucket in buckets]
                expected = (
                    [(-5, None, None), (-4, None, "2"), (2, "B", "c")]
                    if direction == 1
                    else [(-5, None, None), (-4, "2", None), (2, "c", "B")]
                )
                assert winners == expected, (width, direction, winners)

        for width in (32, 33):
            order = {f"tie{i}": 1 for i in range(width - 1)}
            order["_id"] = 1
            hits = {"index": index, "sort": order, "exists": {"path": "_id"}}
            try:
                ids = [row["_id"] for row in collection.aggregate([{"$search": hits}])]
            except OperationFailure as exc:
                assert width == 33 and exc.code == 13103, (width, exc)
            else:
                assert width == 32 and ids == [-3, -2, -1, 1, 2, 3], (width, ids)

        def terms(path, **rest):
            return {"type": "string", "path": path, **rest}

        # Collation applies to downstream MQL, while Search retains binary bucket identity and
        # term order during the router merge. The same test also covers dollar-prefixed names.
        groups = terms("group")
        low = {"type": "number", "path": "_id", "boundaries": [-4, 0]}
        high = {"type": "number", "path": "amount", "boundaries": [0, float(1 << 64)]}
        for prefix in ("", "$"):
            public_facets = {prefix + "Sales": low, prefix + "sales": high, "groups": groups}
            for computed in (False, True):
                operator = {"exists": {"path": "_id"}}
                options = {}
                if computed:
                    options["computedFields"] = {"copy": "$_id"}
                    operator = {"range": {"path": "copy", "gte": -3}}
                stage = {
                    "index": index,
                    "facet": {"operator": operator, "facets": public_facets},
                    "count": {"type": "total"},
                    **options,
                }
                for pipe in (
                    [{"$searchMeta": stage}],
                    [{"$search": stage}, {"$limit": 1}, {"$replaceWith": "$$SEARCH_META"}],
                ):
                    [meta] = collection.aggregate(pipe, collation={"locale": "en", "strength": 1})
                    assert meta["count"]["total"] == 6, meta
                    assert meta["facet"][prefix + "Sales"]["buckets"] == [
                        {"_id": -4, "count": 3}
                    ], meta
                    assert meta["facet"][prefix + "sales"]["buckets"] == [{"_id": 0, "count": 5}], (
                        meta
                    )
                    assert [(b["_id"], b["count"]) for b in meta["facet"]["groups"]["buckets"]] == [
                        ("a", 3),
                        ("A", 2),
                        ("B", 1),
                    ], meta
        tie = {
            "index": index,
            "facet": {
                "operator": {"equals": {"path": "group", "value": "A"}},
                "facets": {"top": terms("rank", numBuckets=1)},
            },
        }
        [meta] = collection.aggregate(
            [{"$searchMeta": tie}],
            collation={
                "locale": "en",
                "numericOrdering": True,
            },
        )
        assert meta["facet"]["top"]["buckets"] == [{"_id": "10", "count": 1}], meta

        count = {"type": "count"}
        # The empty tag ties x and y in frequency and sorts before them. Both public
        # collectors must return the requested number of nonempty buckets.
        for metrics, key in (({}, "count"), ({"aggregations": {"docs": count}}, "docs")):
            for limit in (1, 2):
                facet = terms("tags", numBuckets=limit, **metrics)
                buckets = query({"top": facet})["top"]["buckets"]
                assert buckets == [{"_id": tag, key: 2} for tag in ("x", "y")[:limit]], buckets

        child = terms("tags", aggregations={"v": count})
        tree = {"root": terms("group", facets={"child": child})}
        root = query(tree)["root"]["buckets"]
        assert [(b["_id"], b["count"]["total"]) for b in root] == [("a", 3), ("A", 2), ("B", 1)], (
            root
        )
        assert root[0]["child"]["buckets"] == [], root
        assert root[1]["child"]["buckets"] == [{"_id": "x", "v": 2}, {"_id": "y", "v": 2}]

        deep = query(
            {
                "root": terms(
                    "group",
                    numBuckets=2,
                    facets={
                        "mid": terms(
                            "tags", facets={"leaf": terms("rank", aggregations={"v": count})}
                        ),
                    },
                )
            }
        )["root"]["buckets"]
        assert [(bucket["_id"], bucket["count"]["total"]) for bucket in deep] == [
            ("a", 3),
            ("A", 2),
        ], deep
        assert deep[0]["mid"]["buckets"] == [], deep
        assert [(b["_id"], b["count"]["total"]) for b in deep[1]["mid"]["buckets"]] == [
            ("x", 2),
            ("y", 2),
        ], deep

        for collation in (None, {"locale": "en", "strength": 1, "numericOrdering": True}):
            tree = {
                "price.max": terms(
                    "group",
                    facets={
                        "$tags.all": terms(
                            "tags", aggregations={"c": count, "c.x": count, "$c": count}
                        )
                    },
                )
            }
            root = query(tree, collation)["price.max"]["buckets"]
            assert [(b["_id"], b["count"]["total"]) for b in root] == [
                ("a", 3),
                ("A", 2),
                ("B", 1),
            ], root
            assert root[1]["$tags.all"]["buckets"][0] == {"_id": "x", "c": 2, "c.x": 2, "$c": 2}
            extrema = query(
                {
                    "f": terms(
                        "group",
                        aggregations={
                            "lo": {"type": "min", "path": "rank"},
                            "hi": {"type": "max", "path": "rank"},
                        },
                    )
                },
                collation,
            )["f"]["buckets"]
            first_group = next(bucket for bucket in extrema if bucket["_id"] == "A")
            assert (first_group["lo"], first_group["hi"]) == ("10", "2"), first_group
            for operator, want in (("first", -3), ("last", 1)):
                metric = {"type": operator, "path": "_id"}
                for left, right in (("m", "key_m._0"), ("price.max", "price")):
                    facets = {
                        "f": terms("group", aggregations={left: metric}),
                        "g": terms("group", aggregations={right: metric}),
                    }
                    results = query(facets, collation, sort={"rank": 1, "_id": -1})
                    assert {b["_id"]: b[left] for b in results["f"]["buckets"]}["A"] == want

        bounds = [day, datetime(2026, 2, 1), datetime(2026, 3, 1)]
        dates = {"type": "date", "path": "day", "boundaries": bounds, "default": "$$ordinary"}
        buckets = query({"$dates": {**dates, "aggregations": {"price.min": count}}})["$dates"][
            "buckets"
        ]
        assert [(b["_id"], b["price.min"]) for b in buckets] == [
            (day, 6),
            (bounds[1], 0),
            ("$$ordinary", 0),
        ], buckets
        empty = query(
            {
                "dates": {
                    **dates,
                    "aggregations": {
                        "min": {"type": "min", "path": "rank"},
                        "max": {"type": "max", "path": "rank"},
                    },
                }
            }
        )["dates"]["buckets"]
        assert [(b["min"], b["max"]) for b in empty[1:]] == [(None, None), (None, None)], empty
        for bad in (
            terms("group", aggregations={"_id": count}),
            terms("group", facets={"_id": child}),
        ):
            try:
                query({"_id": bad})
            except OperationFailure as exc:
                assert "_id" in str(exc) and "reserved" in str(exc), exc
            else:
                raise AssertionError("bucket child overwrote its grouping key")

        # A spans two shards. The positive int64 has a residual that a double cannot hold.
        # A second contribution must carry only that residual, preserving counts and winners.
        avg_name = 'average"price'
        metrics = {
            "sum": {"type": "sum", "path": "amount"},
            avg_name: {"type": "avg", "path": "amount"},
            "docs": count,
            "first": {"type": "first", "path": "_id"},
            "last": {"type": "last", "path": "_id"},
        }
        buckets = query({"money": terms("group", aggregations=metrics)}, sort={"_id": 1})
        bucket = next(b for b in buckets["money"]["buckets"] if b["_id"] == "A")
        assert bucket == {
            "_id": "A",
            "sum": 1.0,
            avg_name: 0.5,
            "docs": 2,
            "first": -3,
            "last": 1,
        }, bucket
        assert type(bucket["sum"]) is float and type(bucket[avg_name]) is float, bucket
        edges = {
            "type": "number",
            "path": "amount",
            "boundaries": [0, float(1 << 63)],
            "default": "outside",
            "aggregations": {"docs": count},
        }
        assert query({"amounts": edges})["amounts"]["buckets"] == [
            {"_id": 0, "docs": 5},
            {"_id": "outside", "docs": 1},
        ]
