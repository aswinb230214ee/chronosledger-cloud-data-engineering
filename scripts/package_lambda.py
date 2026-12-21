from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "lambda_src" / "handler.py"
BUILD = ROOT / "build"
ZIP_PATH = BUILD / "ingest_handler.zip"


def main():
    if not SOURCE.exists():
        raise FileNotFoundError(SOURCE)
    BUILD.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(ZIP_PATH, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.write(SOURCE, "handler.py")
    print(f"Created Lambda package: {ZIP_PATH}")


if __name__ == "__main__":
    main()
