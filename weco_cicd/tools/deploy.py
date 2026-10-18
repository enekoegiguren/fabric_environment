"""
Deploy the medallion items to one environment with fabric-cicd, from a local machine.

    python tools/deploy.py --env dev                       # every layer
    python tools/deploy.py --env dev --layers silver gold  # some layers

Each layer folder is deployed with its own fabric/<layer>/config.yml, exactly as the
CI/CD pipeline does with `fab deploy --config fabric/<layer>/config.yml --target_env <env>`.
Signs in with the browser (your user); the pipeline uses the deployment service principal.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from azure.identity import InteractiveBrowserCredential
from fabric_cicd import deploy_with_config

ROOT = Path(__file__).resolve().parent.parent
LAYERS = ["control", "bronze", "silver", "gold"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0].strip())
    parser.add_argument("--env", required=True, help="Environment key in config.yml (dev, pro)")
    parser.add_argument("--layers", nargs="+", default=LAYERS, choices=LAYERS)
    parser.add_argument("--tenant-id", help="Entra tenant, if your account has several")
    args = parser.parse_args(argv)

    credential = InteractiveBrowserCredential(tenant_id=args.tenant_id) if args.tenant_id else InteractiveBrowserCredential()
    for layer in args.layers:
        config = ROOT / "fabric" / layer / "config.yml"
        print(f"\n=== {layer} -> {args.env} ===")
        deploy_with_config(str(config), token_credential=credential, environment=args.env)
    return 0


if __name__ == "__main__":
    sys.exit(main())
