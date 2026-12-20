"""CI guardrail: load every code location independently and validate cross-location AssetKeys."""

import importlib
import sys
from pathlib import Path

import dagster as dg
import yaml

from grid_platform.discovery import validate_code_locations

REPO_ROOT = Path(__file__).resolve().parents[1]


def load_workspace_locations(workspace_file: Path) -> dict[str, dg.Definitions]:
    data = yaml.safe_load(workspace_file.read_text(encoding="utf-8"))
    locations: dict[str, dg.Definitions] = {}

    for entry in data.get("load_from", []):
        py_mod = entry.get("python_module")
        if not py_mod:
            continue
        module_name = py_mod["module_name"]
        location_name = py_mod["location_name"]
        module = importlib.import_module(module_name)

        found_defs = [
            (attr, getattr(module, attr))
            for attr in dir(module)
            if isinstance(getattr(module, attr), dg.Definitions)
        ]
        if len(found_defs) != 1:
            names = [name for name, _ in found_defs]
            raise RuntimeError(
                f"Module '{module_name}' must expose exactly 1 Definitions object, found {names}"
            )
        defs = found_defs[0][1]
        defs.resolve_all_job_defs()
        defs.resolve_asset_graph()
        locations[location_name] = defs

    return locations


def main() -> int:
    workspace_file = REPO_ROOT / "workspace.yaml"
    locations = load_workspace_locations(workspace_file)
    owned = validate_code_locations(locations)

    # Also verify the merged CLI module exposes exactly 1 Definitions object.
    merged_mod = importlib.import_module("grid_platform.definitions")
    merged_defs = [
        attr for attr in dir(merged_mod) if isinstance(getattr(merged_mod, attr), dg.Definitions)
    ]
    if merged_defs != ["defs"]:
        raise RuntimeError(
            f"grid_platform.definitions must expose only 'defs', found {merged_defs}"
        )

    for loc_name, keys in sorted(owned.items()):
        print(f"[OK] {loc_name}: {len(keys)} owned asset(s) loaded and resolved")
    print("[OK] Cross-location AssetKey uniqueness and Python <-> dbt lineage validated")
    return 0


if __name__ == "__main__":
    sys.exit(main())
