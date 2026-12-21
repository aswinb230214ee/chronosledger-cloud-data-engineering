import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.pipeline import run_batch

def main():
    parser = argparse.ArgumentParser(description="Run one ChronosLedger batch locally.")
    parser.add_argument("--batch-dir", required=True)
    parser.add_argument("--output-dir", default="output")
    args = parser.parse_args()
    metrics = run_batch(Path(args.batch_dir), Path(args.output_dir))
    print(json.dumps(metrics, indent=2, default=str))

if __name__ == "__main__":
    main()
