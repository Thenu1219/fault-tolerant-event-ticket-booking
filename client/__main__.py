"""One logical operation per invocation, with flushed JSONL observations."""

import argparse
import asyncio
import json
import os
import sys
from uuid import uuid4

from .retry import BookingClient, ClientInputError, parse_nodes


def _parser():
    parser = argparse.ArgumentParser(description="Fault-tolerant ticket booking client")
    parser.add_argument("--budget", type=float, default=10.0, help="Total seconds (maximum 10)")
    parser.add_argument("--start-node", help="First configured node to contact")
    sub = parser.add_subparsers(dest="operation", required=True)
    sub.add_parser("events")
    seats = sub.add_parser("seats")
    seats.add_argument("--event-id", required=True)
    book = sub.add_parser("book")
    for key in ("client-id", "event-id", "seat-id"):
        book.add_argument("--" + key, required=True)
    book.add_argument("--request-id")
    lookup = sub.add_parser("lookup")
    lookup.add_argument("--request-id", required=True)
    return parser


def _observe(record):
    print(json.dumps(record, ensure_ascii=True, allow_nan=False), flush=True)


def _exit_code(result):
    if result.category == "INVALID_REQUEST":
        return 2
    if result.category in ("OUTCOME_UNKNOWN", "UNAVAILABLE"):
        return 3
    if result.category != "DEFINITIVE":
        raise RuntimeError("Unknown client result category")
    if result.operation == "book":
        return 0 if result.outcome == "CONFIRMED" else 1
    return 0 if result.status == 200 else 1


async def _execute(args, nodes):
    options = {"budget": args.budget, "start_node": args.start_node}
    async with BookingClient(nodes, observer=_observe) as client:
        if args.operation == "book":
            result = await client.book({
                "request_id": str(uuid4()) if args.request_id is None else args.request_id,
                "client_id": args.client_id, "event_id": args.event_id, "seat_id": args.seat_id,
            }, **options)
        elif args.operation == "events":
            result = await client.events(**options)
        elif args.operation == "seats":
            result = await client.seats(args.event_id, **options)
        else:
            result = await client.lookup(args.request_id, **options)
    return _exit_code(result)


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        nodes = parse_nodes(os.environ.get("FTB_CLIENT_NODES"))
        return asyncio.run(_execute(args, nodes))
    except ClientInputError as exc:
        print(f"Invalid input: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("Interrupted; preserve the original booking payload.", file=sys.stderr)
        return 130
    except Exception as exc:
        print(f"Client failure: {type(exc).__name__}; preserve any recorded request ID.",
              file=sys.stderr)
        return 4


if __name__ == "__main__":
    sys.exit(main())
