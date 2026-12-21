#!/usr/bin/env python3
"""Prepare static frontend bundle (dist/) for Vercel deployment.

Copies static HTML assets into dist/ and generates dist/config.js from
environment variables (API_BASE_URL, OSRM_BASE_URL) without baking secrets.
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DIST_DIR = ROOT_DIR / "dist"
ASSETS = ("index.html", "login.html", "arogyamarg.html")


def main() -> None:
    DIST_DIR.mkdir(parents=True, exist_ok=True)
    for name in ASSETS:
        src = ROOT_DIR / name
        if src.is_file():
            shutil.copy2(src, DIST_DIR / name)
    api_base = os.environ.get("API_BASE_URL", "").strip().rstrip("/")
    osrm_base = os.environ.get("OSRM_BASE_URL", "https://router.project-osrm.org").strip().rstrip("/")
    cfg = {"apiBase": api_base, "osrmBase": osrm_base}
    (DIST_DIR / "config.js").write_text(
        f"window.__AAROGYAMARG_CONFIG__ = {json.dumps(cfg)};\n",
        encoding="utf-8",
    )
    print(f"Built frontend into {DIST_DIR} (apiBase={api_base or 'same-origin'})")


if __name__ == "__main__":
    main()
