#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
DANTE BOT - TEK DOSYADAN BASLATMA
Bu dosya, botun kaynak modüllerini sabitlenmiş GitHub commit'inden indirir
ve main.py dosyasını aynı Python süreci içinde başlatır.

Gereksinimler:
  - Python 3.10+
  - Botun mevcut requirements.txt dosyasındaki paketler
  - DISCORD_TOKEN (veya Discord_Token), DATABASE_URL ve isteğe bağlı GROQ_API_KEY

Kullanım:
  python bot_bundle.py

Not: Kaynak kodu .dante_bot_source/ klasörüne açılır. Kalıcı dosyalarınızı
silmez veya mevcut veritabanınızı değiştirmez.
"""
from __future__ import annotations

import os
import sys
import zipfile
import shutil
import tempfile
import urllib.request
from pathlib import Path

REPOSITORY = "heydarlieli0-creator/discord-bot"
COMMIT = "e3d5b8225b24bed239d229a43a4059272cb0bc5d"
ARCHIVE_URL = (
    f"https://github.com/{REPOSITORY}/archive/{COMMIT}.zip"
)
ROOT = Path(__file__).resolve().parent
SOURCE_DIR = ROOT / ".dante_bot_source" / COMMIT
MAIN_FILE = SOURCE_DIR / "main.py"
MAX_ARCHIVE_BYTES = 40 * 1024 * 1024


def download_archive(destination: Path) -> None:
    request = urllib.request.Request(
        ARCHIVE_URL,
        headers={"User-Agent": "DanteBot-SingleFile-Launcher/1.0"},
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        length = response.headers.get("Content-Length")
        if length and int(length) > MAX_ARCHIVE_BYTES:
            raise RuntimeError("Kaynak arsivi izin verilen boyutu asiyor.")
        data = response.read(MAX_ARCHIVE_BYTES + 1)
    if len(data) > MAX_ARCHIVE_BYTES:
        raise RuntimeError("Kaynak arsivi izin verilen boyutu asiyor.")
    destination.write_bytes(data)


def safe_extract(archive: Path, destination: Path) -> None:
    destination_resolved = destination.resolve()
    with zipfile.ZipFile(archive, "r") as bundle:
        members = bundle.infolist()
        for member in members:
            target = (destination / member.filename).resolve()
            if target != destination_resolved and destination_resolved not in target.parents:
                raise RuntimeError("Arsivde guvenli olmayan dosya yolu bulundu.")
        bundle.extractall(destination)


def prepare_source() -> None:
    if MAIN_FILE.is_file():
        return

    SOURCE_DIR.parent.mkdir(parents=True, exist_ok=True)
    temporary_dir = Path(tempfile.mkdtemp(prefix="dante-bot-download-"))
    archive_path = temporary_dir / "source.zip"
    extract_dir = temporary_dir / "extract"

    try:
        print("[DANTE] Kaynak kod GitHub'dan indiriliyor...")
        download_archive(archive_path)
        extract_dir.mkdir(parents=True, exist_ok=True)
        safe_extract(archive_path, extract_dir)

        candidates = list(extract_dir.glob("*/main.py"))
        if len(candidates) != 1:
            raise RuntimeError("Indirilen arsivde beklenen main.py bulunamadi.")

        extracted_root = candidates[0].parent
        staging = SOURCE_DIR.with_name(SOURCE_DIR.name + ".staging")
        if staging.exists():
            shutil.rmtree(staging)
        shutil.copytree(extracted_root, staging)
        if not (staging / "main.py").is_file():
            raise RuntimeError("Kaynak dosyalar eksik indirildi.")

        if SOURCE_DIR.exists():
            shutil.rmtree(SOURCE_DIR)
        staging.rename(SOURCE_DIR)
        print("[DANTE] Kaynak kod hazir.")
    finally:
        shutil.rmtree(temporary_dir, ignore_errors=True)


def main() -> None:
    try:
        prepare_source()
    except Exception as error:
        print(f"[DANTE] Kaynak hazirlanamadi: {type(error).__name__}: {error}")
        print("[DANTE] Internet baglantisini ve GitHub erisimini kontrol et.")
        raise SystemExit(1)

    os.chdir(SOURCE_DIR)
    sys.path.insert(0, str(SOURCE_DIR))
    print("[DANTE] Bot baslatiliyor...")
    main_path = str(MAIN_FILE)
    os.execv(sys.executable, [sys.executable, main_path])


if __name__ == "__main__":
    main()
