"""Verify standalone BSON path semantics across on-disk catalog and index generations."""

import argparse
import hashlib
import os
import shutil
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

import yaml
from bson import json_util
from coexistence_test import Process, port, wait_for
from mongot_standalone import Client, api, decode_bson, encode_bson

MAPPING = {
    "mappings": {
        "dynamic": {"typeSet": "integer"},
        "fields": {
            "title": {"type": "string"},
            "a": {"type": "document", "dynamic": {"typeSet": "decimal"}},
        },
    },
    "typeSets": [
        {
            "name": "integer",
            "types": [
                {"type": "vector", "similarity": "euclidean"},
                {"type": "number", "representation": "int64"},
            ],
        },
        {"name": "decimal", "types": [{"type": "number", "representation": "double"}]},
    ],
}
DOCUMENTS = [
    {"_id": 1, "a.b": 7, "title": "sample"},
    {"_id": 2, "a": {"b": 9.0}, "title": "sample"},
]


def config_for(directory, data, stage):
    address = f"127.0.0.1:{port()}"
    config = directory / f"{stage}.yaml"
    config.write_text(
        yaml.safe_dump(
            {"storage": {"dataPath": str(data)}, "server": {"grpc": {"address": address}}}
        )
    )
    return address, config


@contextmanager
def serve(binary, directory, data, stage):
    address, config = config_for(directory, data, stage)
    process = Process(
        [str(binary), "--config", str(config)],
        directory / f"{stage}.log",
        dict(os.environ, JAVA_TOOL_OPTIONS="-Xms96m -Xmx512m -XX:ActiveProcessorCount=2"),
    ).start()
    try:
        with Client(address, timeout=30) as client:
            wait_for(
                "management startup",
                lambda: client.get_status(api.GetStatusRequest()).management_ready,
                process=process,
            )
            yield client
    finally:
        process.stop()


def ready(client, index_id):
    wait_for(
        "queryable index",
        lambda: client.get_index(api.GetIndexRequest(index_id=index_id)).queryable,
    )


def create(client, name, mapping):
    index_id = client.create_index(
        api.CreateIndexRequest(
            name=name, type=api.INDEX_TYPE_SEARCH, definition_bson=encode_bson(mapping)
        )
    ).index_id
    ready(client, index_id)
    return index_id


def scores(client, index_id):
    query = {
        "text": {
            "path": "title",
            "query": "sample",
            "score": {"function": {"path": {"value": "a.b", "undefined": 1}}},
        }
    }
    result = client.search(
        api.QueryRequest(index_id=index_id, query_bson=encode_bson(query), batch_size=10)
    )
    return {row["_id"]: row["$searchScore"] for row in decode_bson(result.batch_bson)["results"]}


def exported(client, index_id):
    return json_util.loads(
        client.get_index_mappings(api.GetIndexMappingsRequest(index_id=index_id)).definition_json
    )


def hashes(data):
    return {
        p.relative_to(data): hashlib.sha256(p.read_bytes()).digest()
        for p in data.rglob("*")
        if p.is_file()
    }


def verify(predecessor, candidate, directory):
    data = directory / "data"
    with serve(predecessor, directory, data, "seed") as client:
        original = create(client, "original", MAPPING)
        client.upsert_many(original, DOCUMENTS, concern="committed")
        wait_for("original scores", lambda: scores(client, original) == {1: 1.0, 2: 9.0})
        flat = create(client, "flat", {"mappings": {"dynamic": True}})
        client.upsert_many(flat, [{"_id": 3, "title": "flat"}], concern="committed")

    with serve(candidate, directory, data, "reopen") as client:
        ready(client, original)
        assert scores(client, original) == {1: 1.0, 2: 9.0}
        ready(client, flat)
        assert "title" in exported(client, flat)["mappings"]["fields"]
        replay = create(client, "replay", exported(client, original))
        client.upsert_many(replay, DOCUMENTS, concern="visible")
        assert scores(client, replay) == {1: 1.0, 2: 9.0}
        fresh = create(client, "fresh", MAPPING)
        client.upsert_many(fresh, DOCUMENTS, concern="committed")
        wait_for("fresh scores", lambda: scores(client, fresh) == {1: 7.0, 2: 9.0})

    copied = directory / "stopped-copy"
    shutil.copytree(data, copied)
    before = hashes(copied)
    _, config = config_for(directory, copied, "downgrade")
    result = subprocess.run(
        [str(predecessor), "--config", str(config)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode != 0 and "Unsupported standalone catalog version 6" in result.stdout, (
        result.stdout
    )
    assert hashes(copied) == before, "The predecessor changed the stopped catalog or index files"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--predecessor", type=Path, required=True, help="Standalone launcher from c22e261a"
    )
    parser.add_argument(
        "--candidate", type=Path, required=True, help="Standalone launcher under test"
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="mongot-bson-path-upgrade-") as tmp:
        verify(args.predecessor.resolve(), args.candidate.resolve(), Path(tmp))
    print("BSON path upgrade, replay, new-generation scores and downgrade refusal passed")
