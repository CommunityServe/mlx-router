"""Command-line entrypoint for mlx-router."""
from __future__ import annotations

import argparse
import signal
import sys
import threading
from typing import Optional, Sequence

import mlx_router
from mlx_router.config import ConfigError, load_config, resolve_api_key
from mlx_router.server import create_server


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mlx-router",
        description="Sticky OpenAI/Anthropic proxy, dashboard, and pixel display for mlx-serve.",
    )
    parser.add_argument(
        "-c",
        "--config",
        help="Path to JSON configuration file",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Validate the configuration file and exit",
    )
    parser.add_argument(
        "--version",
        action="store_true",
        help="Print version and exit",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.version:
        print(f"mlx-router {mlx_router.__version__}")
        return 0

    if not args.config:
        parser.error("-c/--config is required")

    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2

    if args.check:
        print(f"config ok: {len(cfg['backends'])} backend(s), listen={cfg['listen']}")
        return 0

    try:
        api_key = resolve_api_key(cfg)
    except (ConfigError, OSError) as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2

    app = create_server(cfg, api_key=api_key)
    host, port = app.server_address[:2]
    listen_disp = f"[{host}]:{port}" if ":" in str(host) else f"{host}:{port}"
    print(f"mlx-router {mlx_router.__version__} listening on {listen_disp} ({len(cfg['backends'])} backends)", flush=True)

    def _request_shutdown(signum, frame):
        threading.Thread(target=app.stop, name="mlx-router-shutdown", daemon=True).start()

    prev_term = None
    prev_int = None
    in_main = threading.current_thread() is threading.main_thread()
    if in_main:
        prev_term = signal.signal(signal.SIGTERM, _request_shutdown)
        prev_int = signal.signal(signal.SIGINT, _request_shutdown)

    try:
        app.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        app.stop()
        if in_main:
            signal.signal(signal.SIGTERM, prev_term)
            signal.signal(signal.SIGINT, prev_int)

    return 0
