"""
Upload sample_data/ to the Files of the bronze lakehouse (OneLake), keeping the folder layout.

    python tools/upload_sample_data.py --workspace DEV_TrialEneko_Bronze_Data --lakehouse DEV_TrialEneko_Bronze_LH

sample_data/xlsx/customers/customers.xlsx -> Files/xlsx/customers/customers.xlsx, which is
where controltable_bronze points (source_folder / source_file_name). Data is not part of the
CI/CD: this is only to try the bronze extractor in a non-prod environment.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from urllib.parse import quote

import requests
from azure.identity import InteractiveBrowserCredential

ROOT = Path(__file__).resolve().parent.parent
ONELAKE = "https://onelake.dfs.fabric.microsoft.com"
SCOPE = "https://storage.azure.com/.default"


def upload(session: requests.Session, url: str, data: bytes) -> None:
    session.put(f"{url}?resource=file", headers={"Content-Length": "0"}).raise_for_status()
    session.patch(f"{url}?action=append&position=0", data=data).raise_for_status()
    session.patch(f"{url}?action=flush&position={len(data)}", headers={"Content-Length": "0"}).raise_for_status()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0].strip())
    parser.add_argument("--workspace", required=True, help="Bronze data workspace name")
    parser.add_argument("--lakehouse", required=True, help="Bronze lakehouse name")
    parser.add_argument("--source", default=str(ROOT / "sample_data"), help="Local folder to upload")
    parser.add_argument("--tenant-id")
    args = parser.parse_args(argv)

    credential = InteractiveBrowserCredential(tenant_id=args.tenant_id) if args.tenant_id else InteractiveBrowserCredential()
    session = requests.Session()
    session.headers.update({"Authorization": f"Bearer {credential.get_token(SCOPE).token}", "x-ms-version": "2023-11-03"})

    source = Path(args.source)
    base = f"{ONELAKE}/{quote(args.workspace)}/{quote(args.lakehouse)}.Lakehouse/Files"
    for f in sorted(p for p in source.rglob("*") if p.is_file()):
        rel = f.relative_to(source).as_posix()
        upload(session, f"{base}/{quote(rel)}", f.read_bytes())
        print(f"  + Files/{rel}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
