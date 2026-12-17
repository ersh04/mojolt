"""Install a local-channel package into an external Pixi workspace and test it."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]


def clean_environment():
    """Remove inherited source paths, compiler overrides, and environment prefixes."""
    environment = os.environ.copy()
    for name in tuple(environment):
        if name.startswith(("MODULAR_MOJO_", "MOJO_", "PIXI_PROJECT_", "PIXI_ENVIRONMENT_", "MOJOLT_")):
            environment.pop(name)
    for name in ("CONDA_PREFIX", "CONDA_DEFAULT_ENV", "CONDA_SHLVL", "VIRTUAL_ENV",
                 "PIXI_PROJECT_ROOT", "PIXI_PROJECT_MANIFEST", "PIXI_ENVIRONMENT_NAME",
                 "MOJO", "MOJO_PATH", "MODULAR_MOJO_IMPORT_PATH", "PYTHONPATH", "PYTHONHOME",
                 "MOJOFLAGS", "MOJO_PRECOMPILE_FLAGS", "LDFLAGS", "CPPFLAGS", "CFLAGS",
                 "LIBRARY_PATH", "LD_LIBRARY_PATH", "LD_PRELOAD", "LD_RUN_PATH", "MODULAR_HOME", "CPATH", "C_INCLUDE_PATH", "CPLUS_INCLUDE_PATH",
                 "CC", "AR", "MOJOLT_BUILD_DIR", "MOJOLT_WORKER_FIXTURE"):
        environment.pop(name, None)
    environment["PATH"] = os.pathsep.join(
        item for item in environment["PATH"].split(os.pathsep)
        if not Path(item).resolve().is_relative_to(ROOT)
    )
    environment["PYTHONNOUSERSITE"] = "1"
    return environment


def channel_package(channel, version):
    """Select the latest local build and pin its identity for installation checks."""
    metadata = json.loads((channel / "linux-64/repodata.json").read_text())
    packages = metadata.get("packages.conda", {})
    candidates = [(name, entry) for name, entry in packages.items()
                  if entry["name"] == "mojolt" and entry["version"] == version]
    if not candidates:
        raise ValueError(f"Mojolt {version} is absent from local channel {channel}")
    name, package = max(candidates, key=lambda item: (item[1]["build_number"], item[1].get("timestamp", 0)))
    digest = hashlib.sha256((channel / "linux-64" / name).read_bytes()).hexdigest()
    if digest != package["sha256"]:
        raise ValueError(f"Channel index is stale for {name}; "
                         "run pixi run --locked -e package build-conda to create a new indexed build")
    return package


def write_workspace(workspace, channel, version, package):
    """Use a binary channel dependency and copy tests, never Mojo library sources."""
    channel_url = channel.as_uri()
    quote = json.dumps
    manifest = f'''[workspace]
name = "mojolt-installed-test"
requires-pixi = "==0.84.2"
channels = [{quote(channel_url)}, "https://conda.modular.com/max", "https://prefix.dev/conda-forge"]
platforms = [{{ name = "linux-64-glibc234", platform = "linux-64", glibc = "2.34" }}]

[dependencies]
mojolt = {{ version = "=={version}", build = {quote(package["build"])}, channel = {quote(channel_url)} }}
mojo-compiler = "==1.2.0"
python = ">=3.14,<3.15"

[tasks]
build-example = 'mojo build app.mojo -Xlinker "$CONDA_PREFIX/lib/mojolt/transport.o" -Xlinker -lz -o app'
'''
    (workspace / "pixi.toml").write_text(manifest)
    shutil.copyfile(ROOT / "tests/packaging/server.mojo", workspace / "app.mojo")
    shutil.copytree(ROOT / "tests", workspace / "tests", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    shutil.copytree(ROOT / "native", workspace / "native")
    (workspace / "scripts").mkdir()
    for name in ("test.py", "build.py"):
        shutil.copyfile(ROOT / "scripts" / name, workspace / "scripts" / name)


def test_workspace(pixi, workspace, channel, version):
    """Install and execute every consumer in a workspace without library sources."""
    if workspace.resolve().is_relative_to(ROOT):
        raise ValueError("The installed-package workspace must be outside the Mojolt repository")
    workspace.mkdir(parents=True, exist_ok=True)
    if any(workspace.iterdir()):
        raise ValueError(f"The installed-package workspace must be empty: {workspace}")
    package = channel_package(channel, version)
    write_workspace(workspace, channel, version, package)
    environment = clean_environment()
    environment["MOJOLT_EXPECTED_VERSION"] = version
    environment["MOJOLT_EXPECTED_BUILD"] = package["build"]
    environment["MOJOLT_EXPECTED_SHA256"] = package["sha256"]
    print(f"Testing installed Mojolt in {workspace}", flush=True)
    subprocess.run([pixi, "install", "--manifest-path", str(workspace / "pixi.toml")],
                   cwd=workspace, env=environment, check=True)
    subprocess.run([pixi, "run", "--locked", "--manifest-path", str(workspace / "pixi.toml"),
                    "build-example"], cwd=workspace, env=environment, check=True)
    subprocess.run([pixi, "run", "--locked", "--manifest-path", str(workspace / "pixi.toml"),
                    "python", "tests/packaging/check_installed.py"],
                   cwd=workspace, env=environment, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--channel", type=Path, default=Path("output"))
    parser.add_argument("--workspace", type=Path, help="Keep the clean workspace at this external path")
    parser.add_argument("--pixi", default=os.environ.get("PIXI", "pixi"))
    args = parser.parse_args()
    channel = args.channel.resolve()
    if not (channel / "linux-64/repodata.json").is_file():
        parser.error(f"No indexed local channel at {channel}; run pixi run -e package build-conda first")
    pixi = shutil.which(args.pixi)
    if not pixi:
        parser.error(f"Pixi executable not found: {args.pixi}")
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    if args.workspace:
        test_workspace(pixi, args.workspace.resolve(), channel, version)
    else:
        with tempfile.TemporaryDirectory(prefix="mojolt-installed-") as directory:
            test_workspace(pixi, Path(directory), channel, version)


if __name__ == "__main__":
    main()
