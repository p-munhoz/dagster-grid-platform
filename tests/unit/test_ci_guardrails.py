import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import check_code_locations  # noqa: E402
import check_env_vars  # noqa: E402


def test_real_repo_passes_env_contract_and_code_location_guardrails() -> None:
    errors = check_env_vars.validate_env_contract(
        src_root=REPO_ROOT / "src",
        contract_path=REPO_ROOT / "deploy" / "env.contract.yaml",
        compose_path=REPO_ROOT / "docker-compose.yml",
    )
    assert errors == []
    assert check_code_locations.main() == 0


def test_env_var_ast_guardrail_catches_undocumented_asset_and_secret_leaks(
    tmp_path: Path,
) -> None:
    src_root = tmp_path / "src"
    asset_file = src_root / "grid_platform" / "assets" / "bad_asset.py"
    asset_file.parent.mkdir(parents=True)
    asset_file.write_text(
        'import os\nSECRET = os.getenv("UNDOCUMENTED_API_KEY")\n',
        encoding="utf-8",
    )

    contract = tmp_path / "env.contract.yaml"
    contract.write_text(
        "variables:\n"
        "  AWS_SECRET_ACCESS_KEY:\n"
        "    scope: ingestion\n"
        "    secret: true\n",
        encoding="utf-8",
    )

    compose = tmp_path / "docker-compose.yml"
    compose.write_text(
        "services:\n"
        "  code-grid-analytics:\n"
        "    environment:\n"
        "      AWS_SECRET_ACCESS_KEY: leaked\n"
        "      TYPO_VAR: '1'\n",
        encoding="utf-8",
    )

    errors = check_env_vars.validate_env_contract(src_root, contract, compose)
    joined = "\n".join(errors)
    assert "Asset module 'grid_platform/assets/bad_asset.py'" in joined
    assert "UNDOCUMENTED_API_KEY" in joined
    assert "TYPO_VAR" in joined
    assert "must not receive ingestion secret(s): AWS_SECRET_ACCESS_KEY" in joined
