"""Build and import the standard Kaggle CLI wheel without loading BGE weights."""
import hashlib
import json
import subprocess
import sys
import zipfile
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_built_wheel_exposes_kaggle_cli_imports_and_keeps_worker_lazy(tmp_path, capsys):
    wheel_dir = tmp_path / "wheel"
    wheel_dir.mkdir()
    build = subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            "--no-deps",
            "--wheel-dir",
            str(wheel_dir),
            ".",
        ],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert build.returncode == 0, build.stdout + "\n" + build.stderr

    wheels = sorted(wheel_dir.glob("*.whl"))
    assert len(wheels) == 1, [path.name for path in wheels]
    wheel = wheels[0]
    with zipfile.ZipFile(wheel) as archive:
        members = archive.namelist()

    assert "regional_knowledge/kaggle_protocol.py" in members
    assert "regional_knowledge/kaggle_search.py" in members
    assert members.count("bge_kaggle_worker.py") == 1, (
        "baseline wheel regression: expected the existing worker at the "
        "top-level import path bge_kaggle_worker.py"
    )
    assert not any(
        name.endswith("/bge_kaggle_worker.py") for name in members
    ), "the worker must be included exactly once at the wheel root"

    target = tmp_path / "installed"
    install = subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--no-deps",
            "--target",
            str(target),
            str(wheel),
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert install.returncode == 0, install.stdout + "\n" + install.stderr

    child = r"""
import importlib
import importlib.metadata
import json
from pathlib import Path
import sys

target = Path(sys.argv[1]).resolve()
sys.path.insert(0, str(target))

names = (
    "regional_knowledge.kaggle_protocol",
    "regional_knowledge.kaggle_search",
    "bge_kaggle_worker",
    "psycopg",
)
modules = {name: importlib.import_module(name) for name in names}
for name in names[:3]:
    origin = Path(modules[name].__file__).resolve()
    assert origin.is_relative_to(target), (name, str(origin))
worker = modules["bge_kaggle_worker"]
assert Path(worker.__file__).resolve() == target / "bge_kaggle_worker.py"
assert worker._MODEL_LOAD_COUNT == 0
assert not any(
    name == "torch" or name.startswith("torch.")
    or name == "transformers" or name.startswith("transformers.")
    for name in sys.modules
)

distribution = importlib.metadata.distribution("regional-knowledge-base")
requirements = distribution.requires or []
assert any(requirement.lower().startswith("psycopg[") for requirement in requirements)
assert modules["psycopg"].__file__
print(json.dumps({
    "module_paths": {
        name: str(Path(module.__file__).resolve())
        for name, module in modules.items()
    },
    "worker_model_load_count": worker._MODEL_LOAD_COUNT,
    "torch_loaded": any(name == "torch" or name.startswith("torch.") for name in sys.modules),
    "transformers_loaded": any(
        name == "transformers" or name.startswith("transformers.")
        for name in sys.modules
    ),
    "psycopg_declared_by_wheel": True,
}, sort_keys=True))
"""
    imported = subprocess.run(
        [sys.executable, "-I", "-c", child, str(target)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert imported.returncode == 0, imported.stdout + "\n" + imported.stderr

    receipt = {
        "wheel": wheel.name,
        "bytes": wheel.stat().st_size,
        "sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
    }
    with capsys.disabled():
        print("RKB_PG_005_WHEEL_RECEIPT " + json.dumps(receipt, sort_keys=True), flush=True)
        print("RKB_PG_005_IMPORT_PATHS " + imported.stdout.strip(), flush=True)
