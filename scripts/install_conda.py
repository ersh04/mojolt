"""Validate package versions and install library artifacts into a Conda prefix."""
import argparse
import os
from pathlib import Path
import re
import shutil
import tomllib

ROOT = Path(__file__).resolve().parents[1]


def check_versions():
    """Reject drift between Python metadata, Pixi metadata, and the recipe."""
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    manifest = tomllib.loads((ROOT / "pixi.toml").read_text())
    recipe = (ROOT / "recipe/recipe.yaml").read_text()
    match = re.search(r'^  version: "([^"\n]+)"$', recipe, re.MULTILINE)
    versions = [project["version"], manifest["workspace"]["version"],
                manifest["package"]["version"], match.group(1) if match else None]
    if len(set(versions)) != 1:
        raise ValueError(f"Package versions disagree: {versions}")
    return project["version"]


def install_file(source, destination):
    """Copy a required artifact and create its destination directory."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)


def install(output, prefix):
    """Install the library, native headers, example sources, and license data."""
    files = {
        output / "mojolt.mojoc": prefix / "lib/mojo/mojolt.mojoc",
        output / "native-link.json": prefix / "lib/mojolt/native-link.json",
        output / "transport.o": prefix / "lib/mojolt/transport.o",
        output / "libmojolt_native.a": prefix / "lib/libmojolt_native.a",
        ROOT / "LICENSE": prefix / "share/licenses/mojolt/LICENSE",
        ROOT / "README.md": prefix / "share/doc/mojolt/README.md",
    }
    for header in (ROOT / "native").glob("*.h"):
        files[header] = prefix / "include/mojolt" / header.name
    for example in (ROOT / "examples").glob("*.mojo"):
        files[example] = prefix / "share/mojolt/examples" / example.name
    for source, destination in files.items():
        install_file(source, destination)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Check versions without installing")
    parser.add_argument("--prefix", default=os.environ.get("PREFIX"))
    parser.add_argument("--build-dir", default=os.environ.get("MOJOLT_BUILD_DIR", "build"))
    args = parser.parse_args()
    version = check_versions()
    if args.check:
        print(f"Mojolt {version}: package versions agree")
        return
    if not args.prefix:
        parser.error("--prefix or PREFIX is required")
    install(Path(args.build_dir).resolve(), Path(args.prefix).resolve())


if __name__ == "__main__":
    main()
