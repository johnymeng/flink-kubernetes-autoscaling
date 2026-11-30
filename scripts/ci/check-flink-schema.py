#!/usr/bin/env python3
"""Validate rendered Flink resources against the selected chart's served CRD schemas."""

import argparse
from pathlib import Path

import jsonschema
import yaml


def json_schema(value):
    if isinstance(value, list):
        return [json_schema(item) for item in value]
    if not isinstance(value, dict):
        return value
    schema = {key: json_schema(item) for key, item in value.items()}
    if schema.get("nullable") and isinstance(schema.get("type"), str):
        schema["type"] = [schema["type"], "null"]
    return schema


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("crds", type=Path)
    parser.add_argument("manifests", type=Path, nargs="+")
    args = parser.parse_args()
    validators = {}
    for path in args.crds.glob("*.y*ml"):
        for crd in yaml.safe_load_all(path.read_text()):
            spec = crd["spec"]
            for version in spec["versions"]:
                if version["served"]:
                    key = (f"{spec['group']}/{version['name']}", spec["names"]["kind"])
                    validators[key] = jsonschema.Draft7Validator(
                        json_schema(version["schema"]["openAPIV3Schema"])
                    )

    for path in args.manifests:
        documents = [doc for doc in yaml.safe_load_all(path.read_text()) if doc]
        if not documents:
            raise SystemExit(f"{path}: no Kubernetes resources")
        for document in documents:
            key = (document["apiVersion"], document["kind"])
            if key not in validators:
                raise SystemExit(f"{path}: no served Flink CRD schema for {key}")
            for error in validators[key].iter_errors(document):
                location = ".".join(map(str, error.path))
                raise SystemExit(f"{path}:{location}: {error.message}")
        print(f"{path}: {len(documents)} Flink resources validated")


if __name__ == "__main__":
    main()
