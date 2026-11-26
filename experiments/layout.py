"""Locate controller sources and the individual files sent to Linux workers."""
from pathlib import Path
import runpy
import sys

ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIRS = (
    ROOT / "experiments/components/sender",
    ROOT / "experiments/components/pico",
    ROOT / "experiments/mechanisms/recovery",
    ROOT / "experiments/mechanisms/scale",
    ROOT / "experiments/comparisons/saglu",
    ROOT / "experiments/comparisons/cloudex",
    ROOT / "experiments/comparisons/gstreamer",
    ROOT / "experiments/shared",
    ROOT / "experiments/components/sender/kernel",
)


def use_project_sources():
    """Resolve local modules before the compatibility commands at the project root."""
    paths = [str(directory) for directory in SOURCE_DIRS if str(directory) not in sys.path]
    sys.path[:0] = paths


def source_file(name):
    """Resolve a worker payload by its deployed filename."""
    for directory in SOURCE_DIRS:
        candidate = directory / name
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(name)


def run_command(filename, module_name):
    use_project_sources()
    path = source_file(Path(filename).name)
    if module_name == "__main__":
        runpy.run_path(str(path), run_name="__main__")
    else:
        # An existing caller may import a former top-level command as a module.
        from importlib.util import module_from_spec, spec_from_file_location
        spec = spec_from_file_location(module_name, path)
        module = module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
