"""CI guardrail: AST-scan src/ for env var reads and validate against deploy/env.contract.yaml."""

import ast
import sys
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]


def extract_env_vars_from_python(src_root: Path) -> tuple[set[str], list[tuple[str, str]]]:
    """Return (all_env_vars, asset_layer_violations) discovered via Python AST."""
    found: set[str] = set()
    asset_violations: list[tuple[str, str]] = []

    for py_file in sorted(src_root.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        rel_path = str(py_file.relative_to(src_root))
        in_assets = rel_path.startswith("grid_platform/assets/")

        for node in ast.walk(tree):
            env_name: str | None = None

            # Match os.getenv("VAR", ...) or os.environ.get("VAR", ...) or os.environ.setdefault
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                attr = node.func.attr
                if (
                    attr == "getenv"
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "os"
                    and node.args
                    and isinstance(node.args[0], ast.Constant)
                    and isinstance(node.args[0].value, str)
                ):
                    env_name = node.args[0].value
                elif (
                    attr in ("get", "setdefault")
                    and isinstance(node.func.value, ast.Attribute)
                    and node.func.value.attr == "environ"
                    and node.args
                    and isinstance(node.args[0], ast.Constant)
                    and isinstance(node.args[0].value, str)
                ):
                    env_name = node.args[0].value

            # Match os.environ["VAR"]
            if (
                isinstance(node, ast.Subscript)
                and isinstance(node.value, ast.Attribute)
                and node.value.attr == "environ"
                and isinstance(node.slice, ast.Constant)
                and isinstance(node.slice.value, str)
            ):
                env_name = node.slice.value

            if env_name is not None:
                found.add(env_name)
                if in_assets:
                    asset_violations.append((rel_path, env_name))

    return found, asset_violations


def extract_compose_code_location_env_vars(compose_path: Path) -> dict[str, set[str]]:
    compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    result: dict[str, set[str]] = {}
    for svc_name, svc_cfg in compose.get("services", {}).items():
        if not svc_name.startswith("code-"):
            continue
        env_block = svc_cfg.get("environment", {})
        if isinstance(env_block, dict):
            result[svc_name] = set(env_block.keys())
        elif isinstance(env_block, list):
            result[svc_name] = {item.split("=", 1)[0] for item in env_block}
    return result


def validate_env_contract(
    src_root: Path,
    contract_path: Path,
    compose_path: Path,
) -> list[str]:
    errors: list[str] = []
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    declared_vars: dict[str, dict] = contract.get("variables", {})

    code_vars, asset_violations = extract_env_vars_from_python(src_root)
    for rel_path, var_name in asset_violations:
        errors.append(
            f"Asset module '{rel_path}' reads env var '{var_name}' directly; "
            "move configuration to resources/wiring.py."
        )

    undocumented = sorted(code_vars - set(declared_vars.keys()))
    if undocumented:
        errors.append(
            f"Undocumented env var(s) read in src/: {', '.join(undocumented)}. "
            "Add them to deploy/env.contract.yaml."
        )

    compose_envs = extract_compose_code_location_env_vars(compose_path)
    for svc_name, svc_vars in sorted(compose_envs.items()):
        unknown_compose = sorted(svc_vars - set(declared_vars.keys()))
        if unknown_compose:
            errors.append(
                f"Docker service '{svc_name}' sets undeclared env var(s): "
                f"{', '.join(unknown_compose)}"
            )
        # Least-privilege check: analytics service must never receive ingestion-only secrets.
        if svc_name == "code-grid-analytics":
            leaked_ingestion_secrets = sorted(
                v
                for v in svc_vars
                if declared_vars.get(v, {}).get("scope") == "ingestion"
                and declared_vars.get(v, {}).get("secret")
            )
            if leaked_ingestion_secrets:
                errors.append(
                    f"Service '{svc_name}' must not receive ingestion secret(s): "
                    f"{', '.join(leaked_ingestion_secrets)}"
                )

    return errors


def main() -> int:
    errors = validate_env_contract(
        src_root=REPO_ROOT / "src",
        contract_path=REPO_ROOT / "deploy" / "env.contract.yaml",
        compose_path=REPO_ROOT / "docker-compose.yml",
    )
    if errors:
        for err in errors:
            print(f"[FAIL] {err}", file=sys.stderr)
        return 1

    print("[OK] AST env-var audit and least-privilege Compose check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
