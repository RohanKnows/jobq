"""python -m jobq serve [--db jobs.db] [--port 8080]   |   python -m jobq stats [--db jobs.db]"""

import argparse
import json

from .api import make_server
from .queue import Queue


def main() -> None:
    p = argparse.ArgumentParser(prog="jobq")
    p.add_argument("command", choices=["serve", "stats"])
    p.add_argument("--db", default="jobs.db")
    p.add_argument("--port", type=int, default=8080)
    args = p.parse_args()
    if args.command == "stats":
        print(json.dumps(Queue(args.db).stats(), indent=2))
    else:
        server = make_server(args.db, port=args.port)
        print(f"jobq API on http://127.0.0.1:{args.port} (db: {args.db})")
        server.serve_forever()


if __name__ == "__main__":
    main()
