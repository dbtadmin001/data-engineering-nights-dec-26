"""Controllable local weather HTTP service for load and failure drills."""

from __future__ import annotations

import json
import os
import random
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def scenario() -> dict:
    path = Path(os.getenv("MOCK_WEATHER_SCENARIO_FILE", "/config/scenario.json"))
    return json.loads(path.read_text(encoding="utf-8"))


class Handler(BaseHTTPRequestHandler):
    request_count = 0

    def do_GET(self) -> None:
        if self.path == "/health":
            return self.respond(200, {"status": "alive"})
        config = scenario()
        Handler.request_count += 1
        rng = random.Random(int(config.get("seed", 11)) + Handler.request_count)
        latency = float(config.get("latency_ms", 50))
        latency += rng.uniform(0, float(config.get("jitter_ms", 0)))
        time.sleep(latency / 1000)
        sequence = config.get("sequence", [])
        outcome = sequence[(Handler.request_count - 1) % len(sequence)] if sequence else config.get("outcome", "success")
        if outcome == "timeout":
            time.sleep(float(config.get("timeout_seconds", 30)))
            return
        statuses = {"429": 429, "400": 400, "500": 500, "503": 503, "outage": 503}
        if outcome in statuses:
            return self.respond(statuses[outcome], {"error": f"controlled_{outcome}"})
        if outcome == "malformed":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"{invalid")
            return
        self.respond(200, {
            "current": {"time": "2026-01-01T00:00", "wind_speed_10m": 8.2, "wind_direction_10m": 180, "weather_code": 2},
            "current_units": {"wind_speed_10m": "m/s"},
        })

    def respond(self, status: int, payload: dict) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        print(json.dumps({"service": "mock-weather", "message": format % args}))


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", int(os.getenv("MOCK_WEATHER_PORT", "8090"))), Handler).serve_forever()
