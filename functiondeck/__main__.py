"""Queue and execute only exact versions of packaged synthetic functions."""

import argparse
import json
import sqlite3
from pathlib import Path

from .catalog import CATALOG
from .dispatcher import Dispatcher
from .store import Store


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, help="Dedicated private ledger directory")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("catalog", help="List immutable entries and argument schemas")
    commands.add_parser("submit", help="Enqueue validated JSON").add_argument("request")
    commands.add_parser("run", help="Dispatch a bounded snapshot")
    commands.add_parser("metrics", help="Count invocations and attempts separately")
    for action in ("history", "retry", "cancel"):
        commands.add_parser(action).add_argument("request_id")
    args = parser.parse_args()
    if args.command == "catalog":
        print(
            json.dumps(
                [
                    {"function": name, "version": version, "input": model.model_json_schema()}
                    for (name, version), (model, _) in CATALOG.items()
                ],
                indent=2,
            )
        )
        return
    if args.root is None:
        parser.error("provide --root for ledger commands")
    try:
        store = Store(args.root, create=args.command == "submit")
        match args.command:
            case "submit":
                result = store.submit(args.request)
            case "run":
                result = Dispatcher(store).run()
            case "metrics":
                result = store.metrics()
            case "history":
                result = store.history(args.request_id)
            case "retry":
                result = {"state": store.retry(args.request_id)}
            case "cancel":
                result = {"cancellation": store.cancel(args.request_id)}
    except (OSError, sqlite3.Error):
        parser.error("storage or process unavailable")
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
