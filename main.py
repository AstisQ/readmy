from __future__ import annotations

import json
import logging
import os
import math
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import Request, urlopen

# =========================
# OPTIONAL DOTENV FIX
# =========================

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None


# =========================
# PROMETHEUS OPTIONAL
# =========================

try:
    from prometheus_client import (
        CONTENT_TYPE_LATEST,
        Counter,
        Gauge,
        Histogram,
        generate_latest,
    )

    PROMETHEUS_AVAILABLE = True
except ImportError:
    CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"
    Counter = Gauge = Histogram = None
    generate_latest = None
    PROMETHEUS_AVAILABLE = False


# =========================
# CONFIG + LOGGING
# =========================

STEAM_API_BASE = "https://api.steampowered.com"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8000
LOGGER = logging.getLogger("steam_stats_api")


def setup_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        force=True,
    )


def load_env() -> None:
    if load_dotenv:
        load_dotenv()

    env_path = Path(".env")
    if not env_path.exists():
        LOGGER.warning(".env not found")
        return

    for line in env_path.read_text(encoding="utf-8").splitlines():
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


# =========================
# API KEY SAFE GET
# =========================


def get_api_key() -> str:
    key = os.getenv("STEAM_API_KEY", "").strip()
    if not key:
        raise RuntimeError("STEAM_API_KEY is missing")
    return key


# =========================
# SIMPLE MATH HELPERS
# =========================


def achievement_rate(total: int, earned: int) -> float:
    return round(earned / total, 3) if total else 0.0


def popularity(playtime_minutes: int) -> float:
    return round(math.log(playtime_minutes + 1), 3)


# =========================
# STEAM API CALL
# =========================


def steam_get(
    interface: str, method: str, version: str, params: dict[str, Any]
) -> dict[str, Any]:
    base = f"{STEAM_API_BASE}/{interface}/{method}/{version}/"

    full_params = {"key": get_api_key(), "format": "json", **params}
    url = f"{base}?{urlencode(full_params)}"

    LOGGER.info("Steam request: %s/%s/%s", interface, method, version)

    try:
        req = Request(url, headers={"User-Agent": "steam-api-local"})
        with urlopen(req, timeout=12) as resp:
            return json.loads(resp.read().decode("utf-8"))

    except HTTPError as e:
        LOGGER.error("Steam HTTP error: %s", e.code)
        raise RuntimeError(f"Steam error {e.code}")

    except URLError as e:
        LOGGER.error("Steam connection error: %s", e)
        raise RuntimeError("Steam unreachable")


# =========================
# BUSINESS LOGIC
# =========================


def build_game(game: dict[str, Any]) -> dict[str, Any]:
    playtime = game.get("playtime_forever", 0)

    return {
        "appid": game.get("appid"),
        "name": game.get("name"),
        "playtime_minutes": playtime,
        "playtime_hours": round(playtime / 60, 2),
        "popularity": popularity(playtime),
    }


def get_owned_games(steamid: str) -> list[dict[str, Any]]:
    data = steam_get(
        "IPlayerService",
        "GetOwnedGames",
        "v1",
        {
            "steamid": steamid,
            "include_appinfo": 1,
            "include_played_free_games": 1,
        },
    )

    return data.get("response", {}).get("games", [])


def build_stats(steamid: str) -> dict[str, Any]:
    games = get_owned_games(steamid)

    parsed = [build_game(g) for g in games]

    total_playtime = sum(g["playtime_minutes"] for g in parsed)

    return {
        "steamid": steamid,
        "games_count": len(parsed),
        "total_playtime_minutes": total_playtime,
        "total_playtime_hours": round(total_playtime / 60, 2),
        "games": parsed,
    }


# =========================
# ROUTER
# =========================


def route(path: str, query: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
    if path == "/health":
        return 200, {"ok": True}

    if path == "/stats":
        steamid = query.get("steamid", [""])[0]
        if not steamid:
            return 400, {"error": "steamid required"}

        return 200, build_stats(steamid)

    return 404, {"error": "not found"}


# =========================
# HTTP SERVER
# =========================


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query)

        try:
            status, data = route(parsed.path, query)
        except Exception as e:
            status, data = 500, {"error": str(e)}

        body = json.dumps(data, ensure_ascii=False).encode("utf-8")

        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


# =========================
# MAIN
# =========================


def main():
    setup_logging()
    load_env()

    host = os.getenv("HOST", DEFAULT_HOST)
    port = int(os.getenv("PORT", DEFAULT_PORT))

    server = ThreadingHTTPServer((host, port), Handler)
    LOGGER.info("Server running -> http://%s:%s", host, port)

    server.serve_forever()


if __name__ == "__main__":
    main()
