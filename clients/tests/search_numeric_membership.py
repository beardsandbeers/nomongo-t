"""Compare Search numeric filters and counts with MongoDB on the same stored BSON values."""

from datetime import datetime
from time import monotonic, sleep

from bson import Int64
from pymongo.errors import OperationFailure


def check_numeric_membership(collection):
    gap = 2**53
    lo, hi = -(2**63), 2**63 - 1
    integers = [lo, -gap - 1, -1, 0, 1, gap, gap + 1, gap + 2, hi]
    doubles = [
        float("-inf"),
        -float(gap),
        -1.5,
        -0.0,
        0.0,
        float(gap),
        float(gap + 2),
        float("inf"),
        float("nan"),
    ]
    # Put pairs with distinct BSON inputs but identical double encodings on different shards.
    mixed = [
        float(gap),
        Int64(gap + 3),
        -float(gap),
        Int64(hi),
        Int64(gap + 1),
        float(gap + 4),
        Int64(-gap - 1),
        float(hi),
        Int64(123456789012345678),
    ]
    array_lower, array_upper = Int64(gap + 1), Int64(gap + 3)
    mixed_arrays = {-4: [array_lower, array_upper], 0: [Int64(gap + 2)]}
    # Each pair gives the original BSON value and the int64 key written by Search.
    int64_keys = [
        (1.5, 1),
        (1.9, 1),
        (1, 1),
        (float(2**63), hi),
        (1e19, hi),
        (float("inf"), hi),
        (float("-inf"), lo),
        (float("nan"), 0),
        (0, 0),
    ]
    collection.insert_many(
        [
            {
                "_id": i - 4,
                "i": Int64(n),
                "d": d,
                "mixed": value,
                "lossy": original,
                "storedInt64": Int64(stored),
                "mixedArray": mixed_arrays.get(i - 4, []),
                "key.alias": 1 if i % 2 == 0 else 8,
                "key": {"alias": 10 if i % 3 == 0 else 1},
                "items.v": 1 if i % 2 == 0 else 4,
                "items": [{"v": -1}],
                "observed": {"mixed": value},
                "factor": 3,
                "unit": 1.0,
            }
            for i, (n, d, value, (original, stored)) in enumerate(
                zip(integers, doubles, mixed, int64_keys, strict=True)
            )
        ]
    )
    number = {"type": "number", "representation": "int64"}
    fields = {
        "i": number,
        "lossy": number,
        "d": {"type": "number", "representation": "double", "indexIntegers": False},
        "mixed": {"type": "number"},
        "mixedArray": {"type": "number"},
        # Each document stores both spellings, so they use different lookup representations.
        "key.alias": number,
        "key": {"type": "document", "fields": {"alias": {"type": "number"}}},
        "items.v": {"type": "number"},
        "items": {"type": "embeddedDocuments", "storedSource": True, "fields": {"v": number}},
        "observed": {"type": "document", "dynamic": True},
        "_id": number,
    }
    for partitions in (1, 2):
        index = f"numbers{partitions}"
        definition = {
            "numPartitions": partitions,
            "storedSource": True,
            "mappings": {"dynamic": False, "fields": fields},
        }
        collection.database.command(
            {
                "createSearchIndexes": collection.name,
                "indexes": [{"name": index, "definition": definition}],
            }
        )

        def ids(pipeline):
            return sorted(doc["_id"] for doc in collection.aggregate(pipeline, batchSize=1))

        deadline = monotonic() + 120
        while True:
            try:
                if len(ids([{"$search": {"index": index, "exists": {"path": "_id"}}}])) == len(
                    integers
                ):
                    break
            except OperationFailure as exc:
                if not any(
                    state in str(exc) for state in ("UNKNOWN", "NOT_STARTED", "INITIAL_SYNC")
                ):
                    raise
            if monotonic() >= deadline:
                raise TimeoutError(f"{index} did not return all fixture documents")
            sleep(0.5)

        def check_filter(operator, match, *, index=index, **options):
            stage = {"index": index, **options, **operator, "count": {"type": "total"}}
            expected = ids([{"$match": match}])
            hits = ids([{"$search": stage}])
            metadata = list(collection.aggregate([{"$searchMeta": stage}]))
            assert hits == expected, (stage, hits, expected)
            assert metadata[0]["count"]["total"] == len(expected), (stage, metadata, expected)

        def check(operator, predicate, **options):
            check_filter(operator, {"$expr": predicate}, **options)

        alias_values = ["$key.alias", {"$getField": "key.alias"}]
        for op, value in (("equals", 10), ("in", [10])):
            check({op: {"path": "key.alias", "value": value}}, {"$in": [10, alias_values]})
        split_alias = [
            {"range": {"path": "key.alias", "gte": 4}},
            {"range": {"path": "key.alias", "lte": 6}},
        ]
        split_match = {
            "$and": [{"$gte": [{"$max": alias_values}, 4]}, {"$lte": [{"$min": alias_values}, 6]}]
        }
        for options in ({}, {"computedFields": {"unused": 1}}):
            check({"range": {"path": "key.alias", "gte": 4, "lte": 6}}, False, **options)
            for ordered in (split_alias, list(reversed(split_alias))):
                check({"compound": {"filter": ordered}}, split_match, **options)

        # The literal root field and the embedded child have the same Search path.
        # Only the child inherits the computed declaration and its range comparison.
        declarations = {"computedFields": {"items.v": 3}}
        for options in ({}, declarations):
            check(
                {"range": {"path": "items.v", "gte": 0, "lte": 2}},
                {"$eq": [{"$getField": "items.v"}, 1]},
                **options,
            )
            check({"range": {"path": "items.v", "gt": -0.0, "lte": 0.0}}, False, **options)
            check(
                {
                    "embeddedDocument": {
                        "path": "items",
                        "operator": {"range": {"path": "items.v", "gte": 3, "lte": 3}},
                    }
                },
                bool(options),
                **options,
            )
            # Reversing the signed zeros is a different error in each comparison order.
            reversed_range = {"range": {"path": "items.v", "gt": 0.0, "lte": -0.0}}
            child_range = {"embeddedDocument": {"path": "items", "operator": reversed_range}}
            for predicate, reason in (
                (reversed_range, "greater than"),
                (child_range, "inclusive" if options else "greater than"),
            ):
                try:
                    ids([{"$search": {"index": index, **options, **predicate}}])
                except OperationFailure as exc:
                    assert reason in exc.details["errmsg"], (predicate, options, exc)
                else:
                    raise AssertionError(f"accepted invalid interval {predicate} with {options}")

        # A physical lookup compares its operand exactly with the stored int64. A computed
        # identity on the same row can still distinguish doubles that share an indexed key.
        for operand in (1, 1.5, float(2**63), float("inf"), float("-inf"), float("nan"), 0):
            for op, value in (("equals", operand), ("in", [operand])):
                check_filter({op: {"path": "lossy", "value": value}}, {"storedInt64": operand})
                check(
                    {op: {"path": "sourceDouble", "value": value}},
                    {"$eq": ["$lossy", operand]},
                    computedFields={"sourceDouble": "$lossy"},
                )
            for op in ("lt", "lte", "gt", "gte"):
                check_filter(
                    {"range": {"path": "lossy", op: operand}}, {"storedInt64": {"$" + op: operand}}
                )

        nan = float("nan")
        for op in ("lt", "lte", "gt", "gte"):
            check_filter({"range": {"path": "d", op: nan}}, {"d": {"$" + op: nan}})
            check(
                {"range": {"path": "sourceDouble", op: nan}},
                {"$" + op: ["$d", nan]},
                computedFields={"sourceDouble": "$d"},
            )

        for op, value in (("equals", array_lower), ("in", [array_lower])):
            check({op: {"path": "mixedArray", "value": value}}, {"$eq": ["$_id", -4]})
        # Only row 0 has an element strictly between the two encoded edges. On row -4,
        # opposite elements satisfy the independent filters even when range merging is enabled.
        check(
            {"range": {"path": "mixedArray", "gt": array_lower, "lt": array_upper}},
            {"$eq": ["$_id", 0]},
        )
        split = [
            {"range": {"path": "mixedArray", "gt": array_lower}},
            {"range": {"path": "mixedArray", "lt": array_upper}},
        ]
        check({"compound": {"filter": split}}, {"$in": ["$_id", [-4, 0]]})

        for column, operands in (
            ("i", [1.5, -1.5, 0.5, -0.5, 1.0, float(gap), float("inf"), float("nan")]),
            ("d", [Int64(gap + 1), Int64(lo), Int64(hi), float("inf"), float("nan")]),
        ):
            for operand in operands:
                for path, declarations in [
                    (column, {}),
                    ("v", {"computedFields": {"v": "$" + column}}),
                ]:
                    check(
                        {"in": {"path": path, "value": [operand]}},
                        {"$in": ["$" + column, [operand]]},
                        **declarations,
                    )
                    check(
                        {"equals": {"path": path, "value": operand}},
                        {"$eq": ["$" + column, operand]},
                        **declarations,
                    )

        for column, boundary in [
            ("i", float(gap)),
            ("i", -float(gap)),
            ("i", float(hi)),
            ("d", Int64(gap + 1)),
            ("d", Int64(-gap - 1)),
            ("d", Int64(hi)),
        ]:
            for op in ("gt", "gte", "lt", "lte"):
                # The physical Search range has a distinct native NaN ordering.
                eligible = {"$ne": ["$" + column, float("nan")]}
                check(
                    {
                        "compound": {
                            "filter": [{"range": {"path": column, op: boundary}}],
                            "mustNot": [{"equals": {"path": column, "value": float("nan")}}],
                        }
                    },
                    {"$and": [eligible, {"$" + op: ["$" + column, boundary]}]},
                )

        # Default numeric mappings encode both inputs and lookup operands as doubles. A
        # computed identity reads the original BSON value and distinguishes the colliding pair.
        for path in ("mixed", "observed.mixed", "sourceValue"):
            computed = path == "sourceValue"
            options = {"computedFields": {path: "$mixed"}} if computed else {}
            value = "$mixed" if computed else {"$toDouble": "$mixed"}
            for operand in map(Int64, (gap + 1, gap + 3, -gap - 1, hi, 123456789012345678)):
                bound = operand if computed else {"$toDouble": operand}
                equality = {"$eq": [value, bound]}
                check({"equals": {"path": path, "value": operand}}, equality, **options)
                check({"in": {"path": path, "value": [operand]}}, equality, **options)
                check(
                    {"range": {"path": path, "gte": operand, "lte": operand}}, equality, **options
                )
                for op in ("gt", "gte", "lt", "lte"):
                    check(
                        {"range": {"path": path, op: operand}},
                        {"$" + op: [value, bound]},
                        **options,
                    )

        # These paths use different encodings. Rounding the operand once for the whole
        # path list would incorrectly add the row whose doubles-only field contains gap.
        values = [Int64(gap + 1), Int64(-gap - 1)]
        check(
            {"in": {"path": ["mixed", "d", "i"], "value": values}},
            {
                "$or": [
                    {"$in": [{"$toDouble": "$mixed"}, [float(v) for v in values]]},
                    {"$in": ["$d", values]},
                    {"$in": ["$i", values]},
                ]
            },
        )
        check(
            {"range": {"path": ["d", "mixed"], "gte": values[0], "lte": values[0]}},
            {
                "$or": [
                    {"$eq": ["$d", values[0]]},
                    {"$eq": [{"$toDouble": "$mixed"}, float(values[0])]},
                ]
            },
        )

        # A bucket boundary in a mixed-source double column uses the same rounded key as
        # an inclusive range. A doubles-only column still compares the original int64 boundary.
        bounds = [Int64(gap + 1), Int64(gap + 3)]
        for path in ("mixed", "observed.mixed", "d"):
            value = "$d" if path == "d" else {"$toDouble": "$mixed"}
            lower, upper = bounds if path == "d" else map(float, bounds)
            inside = ids(
                [
                    {
                        "$match": {
                            "$expr": {"$and": [{"$gte": [value, lower]}, {"$lt": [value, upper]}]}
                        }
                    }
                ]
            )
            for with_metric in (False, True):
                facet = {"type": "number", "path": path, "boundaries": bounds, "default": "outside"}
                count_key = "count"
                if with_metric:
                    facet["aggregations"] = {"members": {"type": "count"}}
                    count_key = "members"
                stage = {
                    "index": index,
                    "facet": {"operator": {"exists": {"path": "_id"}}, "facets": {"values": facet}},
                }
                metadata = next(collection.aggregate([{"$searchMeta": stage}]))
                buckets = {b["_id"]: b[count_key] for b in metadata["facet"]["values"]["buckets"]}
                assert buckets == {
                    bounds[0]: len(inside),
                    "outside": len(integers) - len(inside),
                }, (stage, buckets, inside)

        for zero in (0, 0.0, -0.0):
            check(
                {"range": {"path": "v", "gte": float("nan"), "lte": zero}},
                {"$lte": ["$d", zero]},
                computedFields={"v": "$d"},
            )
        zero_filters = [
            {"range": {"path": "d", "gte": Int64(0)}},
            {"range": {"path": "d", "lte": -0.0}},
        ]
        for options in ({}, {"computedFields": {"unused": 1}}):
            for ordered in (zero_filters, list(reversed(zero_filters))):
                check({"compound": {"filter": ordered}}, {"$eq": ["$d", 0]}, **options)
        finite_or_infinite = {
            "$and": [{"$gte": ["$d", float("-inf")]}, {"$lte": ["$d", float("inf")]}]
        }
        halves = [
            {"range": {"path": "d", "gte": float("-inf")}},
            {"range": {"path": "d", "lte": float("inf")}},
        ]
        for ordered in (halves, list(reversed(halves))):
            for declarations in ({}, {"computedFields": {"unused": 1}}):
                check({"compound": {"filter": ordered}}, finite_or_infinite, **declarations)

        expression = {"$multiply": ["$i", "$factor", "$unit"]}
        product = next(
            collection.aggregate(
                [{"$match": {"i": Int64(gap + 1)}}, {"$project": {"v": expression}}]
            )
        )["v"]
        for op in ("equals", "range"):
            args = {"value": product} if op == "equals" else {"gte": product, "lte": product}
            check(
                {op: {"path": "product", **args}},
                {"$eq": [expression, product]},
                computedFields={"product": expression},
            )
        for null_expr in (
            {"$multiply": [None, "$i"]},
            {"$divide": [None, "$i"]},
            {"$subtract": [None, datetime(2030, 1, 1)]},
        ):
            check(
                {"range": {"path": "v", "gte": datetime(2030, 1, 1)}},
                {"$gte": [null_expr, datetime(2030, 1, 1)]},
                computedFields={"v": null_expr},
            )
