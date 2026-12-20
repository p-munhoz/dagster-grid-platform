import importlib
import pkgutil
from dataclasses import dataclass, field

import dagster as dg
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)


@dataclass
class DiscoveredDefinitions:
    assets: list[dg.AssetsDefinition | dg.AssetSpec] = field(default_factory=list)
    asset_checks: list[dg.AssetChecksDefinition] = field(default_factory=list)
    jobs: list[dg.JobDefinition | UnresolvedAssetJobDefinition] = field(default_factory=list)
    schedules: list[dg.ScheduleDefinition] = field(default_factory=list)
    sensors: list[dg.SensorDefinition] = field(default_factory=list)


def discover_in_modules(module_names: list[str]) -> DiscoveredDefinitions:
    """Walk Python packages/modules and collect Dagster definitions deduplicated by identity."""
    discovered = DiscoveredDefinitions()
    seen_ids: set[int] = set()

    def _add(target: list, obj: object) -> None:
        if id(obj) not in seen_ids:
            seen_ids.add(id(obj))
            target.append(obj)

    def _scan_module(mod_name: str) -> None:
        module = importlib.import_module(mod_name)
        for attr_name in dir(module):
            if attr_name.startswith("_"):
                continue
            obj = getattr(module, attr_name)
            if isinstance(obj, dg.AssetChecksDefinition):
                _add(discovered.asset_checks, obj)
            elif isinstance(obj, (dg.AssetsDefinition, dg.AssetSpec)):
                _add(discovered.assets, obj)
            elif isinstance(obj, (dg.JobDefinition, UnresolvedAssetJobDefinition)):
                _add(discovered.jobs, obj)
            elif isinstance(obj, dg.ScheduleDefinition):
                _add(discovered.schedules, obj)
            elif isinstance(obj, dg.SensorDefinition):
                _add(discovered.sensors, obj)

        if hasattr(module, "__path__"):
            for mod_info in sorted(
                pkgutil.walk_packages(module.__path__, prefix=f"{module.__name__}."),
                key=lambda item: item.name,
            ):
                _scan_module(mod_info.name)

    for name in module_names:
        _scan_module(name)

    return discovered


def _collect_owned_asset_keys(defs: dg.Definitions) -> set[dg.AssetKey]:
    """Return AssetKeys materialized (owned) by a Definitions object, excluding external specs."""
    owned: set[dg.AssetKey] = set()
    for item in defs.assets or []:
        if isinstance(item, dg.AssetsDefinition):
            owned.update(item.keys)
    return owned


def _collect_external_dep_keys(defs: dg.Definitions) -> set[dg.AssetKey]:
    """Return upstream AssetKeys referenced by assets in defs that are not owned by defs."""
    owned = _collect_owned_asset_keys(defs)
    referenced: set[dg.AssetKey] = set()
    for item in defs.assets or []:
        if isinstance(item, dg.AssetsDefinition):
            referenced.update(item.dependency_keys)
    return referenced - owned


def validate_code_locations(locations: dict[str, dg.Definitions]) -> dict[str, set[dg.AssetKey]]:
    """Verify global AssetKey uniqueness and cross-location dependency integrity.

    Raises ValueError if two code locations own the same AssetKey or if an upstream
    cross-location dependency points to an AssetKey that no code location owns.
    """
    owner_by_key: dict[dg.AssetKey, str] = {}
    owned_by_location: dict[str, set[dg.AssetKey]] = {}

    for loc_name, defs in locations.items():
        owned = _collect_owned_asset_keys(defs)
        owned_by_location[loc_name] = owned
        for key in owned:
            if key in owner_by_key:
                raise ValueError(
                    f"Duplicate AssetKey '{key.to_user_string()}' owned by both "
                    f"'{owner_by_key[key]}' and '{loc_name}'."
                )
            owner_by_key[key] = loc_name

    for loc_name, defs in locations.items():
        external_deps = _collect_external_dep_keys(defs)
        missing = sorted(
            key.to_user_string() for key in external_deps if key not in owner_by_key
        )
        if missing:
            raise ValueError(
                f"Code location '{loc_name}' depends on unresolved AssetKey(s): "
                f"{', '.join(missing)}"
            )

    return owned_by_location
