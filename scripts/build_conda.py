import argparse
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]


def build_channel(channel, build_dir):
    """Build a package with a new build number and refresh the local channel index."""
    subprocess.run([
        "rattler-build", "publish", str(ROOT / "recipe/recipe.yaml"),
        "--to", channel.resolve().as_uri(),
        "--output-dir", str(build_dir.resolve()),
        "--build-number", "+1",
        "-c", "https://conda.modular.com/max",
        "-c", "https://prefix.dev/conda-forge",
    ], cwd=ROOT, check=True)


def main():
    """Read channel and intermediate-file paths from command arguments."""
    parser = argparse.ArgumentParser(description="Build and index a local Conda channel")
    parser.add_argument("--channel", type=Path, default=ROOT / "output")
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build/conda-channel")
    args = parser.parse_args()
    build_channel(args.channel, args.build_dir)


if __name__ == "__main__":
    main()
