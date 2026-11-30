#!/usr/bin/env python3
"""Read the suite inventory and fail when Maven did not execute its required tests."""

import argparse
from fnmatch import fnmatchcase
from pathlib import Path
from xml.etree import ElementTree

import yaml

INVENTORY = Path(__file__).with_name("test-suites.yaml")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("component", choices=("runtime", "operator"))
    parser.add_argument("root", type=Path)
    parser.add_argument("--selectors", action="store_true")
    parser.add_argument("--module")
    args = parser.parse_args()
    suites = yaml.safe_load(INVENTORY.read_text())[args.component]
    if not suites or any(not tests for tests in suites.values()):
        parser.error("suite inventory has an empty component or module")
    if args.module:
        if args.module not in suites:
            parser.error(f"unknown {args.component} module: {args.module}")
        suites = {args.module: suites[args.module]}
    if args.selectors:
        print(",".join(test for tests in suites.values() for test in tests))
        return

    missing = []
    for module, required in suites.items():
        reports = (args.root / module / "target/surefire-reports").glob("TEST-*.xml")
        executed = {}
        for path in sorted(reports):
            report = ElementTree.parse(path).getroot()
            if any(
                int(report.get(attribute, 0)) for attribute in ("errors", "failures")
            ):
                raise SystemExit(f"Failed tests in {path}")
            if int(report.get("tests", 0)) > int(report.get("skipped", 0)):
                suite = report.attrib["name"].rsplit(".", 1)[-1]
                executed.setdefault(suite, set()).update(
                    case.attrib["name"].split("(", 1)[0].split("[", 1)[0]
                    for case in report.findall("testcase")
                    if case.find("skipped") is None
                )
        print(f"{module}: {len(executed)} suites with executed tests")
        for selector in required:
            suite, _, patterns = selector.partition("#")
            methods = executed.get(suite, set())
            if not methods or (
                patterns
                and not all(
                    any(fnmatchcase(method, pattern) for method in methods)
                    for pattern in patterns.split("+")
                )
            ):
                missing.append(f"{module}/{selector}")
    if missing:
        raise SystemExit("Required suites did not execute:\n" + "\n".join(missing))


if __name__ == "__main__":
    main()
