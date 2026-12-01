#!/usr/bin/env python3
"""Register the htcondor-runner app (and, for test tenants, an exec system).

Usage:
  register.py --base-url URL --token-file F \
      --exec-system ID --app-archive PATH [--create-system ROOTDIR]

The token file holds a Tapis access token, e.g. one written by
`tapis-token refresh --access-token-out F`. Test tenants may use
--username and --password-file (the password grant) instead.

Uploads the app archive to the exec system with the Files API, then creates
the app with the Apps API. Standard library only.
"""
import argparse
import json
import sys
import urllib.error
import urllib.request
import uuid


def call(base, method, path, token=None, body=None, raw=None, ctype=None):
    headers = {}
    data = None
    if token:
        headers["X-Tapis-Token"] = token
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    if raw is not None:
        data = raw
        headers["Content-Type"] = ctype
    req = urllib.request.Request(base + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req) as resp:
            text = resp.read().decode()
            return resp.status, (json.loads(text) if text.startswith("{") else text)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", required=True)
    ap.add_argument("--token-file", help="file holding a Tapis access token")
    ap.add_argument("--username", help="test tenants: password grant user")
    ap.add_argument("--password-file", help="test tenants: password grant password file")
    ap.add_argument("--exec-system", required=True)
    ap.add_argument("--app-archive", required=True)
    ap.add_argument("--app-id", default="htcondor-runner")
    ap.add_argument("--app-version", default="1.0")
    ap.add_argument("--create-system", metavar="ROOTDIR",
                    help="also create a LINUX exec system (test tenants only)")
    a = ap.parse_args()
    base = a.base_url.rstrip("/")
    if a.token_file:
        token = open(a.token_file).read().strip()
    elif a.username and a.password_file:
        password = open(a.password_file).read().strip()
        st, r = call(base, "POST", "/v3/oauth2/tokens",
                     body={"username": a.username, "password": password, "grant_type": "password"})
        if st != 200:
            sys.exit(f"token: HTTP {st}: {r}")
        token = r["result"]["access_token"]["access_token"]
    else:
        sys.exit("give --token-file, or --username and --password-file")

    if a.create_system:
        system = {
            "id": a.exec_system, "systemType": "LINUX", "host": "localhost",
            "defaultAuthnMethod": "PKI_KEYS", "effectiveUserId": "${apiUserId}",
            "rootDir": a.create_system, "canExec": True, "jobWorkingDir": "workdir",
            "jobRuntimes": [{"runtimeType": "ZIP"}],
            "canRunBatch": True, "batchScheduler": "SLURM",
            "batchLogicalQueues": [{"name": "normal", "hpcQueueName": "normal"}],
            "batchDefaultLogicalQueue": "normal",
        }
        st, r = call(base, "POST", "/v3/systems", token, body=system)
        if st not in (200, 201, 409):
            sys.exit(f"create system: HTTP {st}: {r}")
        print(f"system {a.exec_system}: HTTP {st}")

    archive_name = f"{a.app_id}-{a.app_version}.tgz"
    boundary = uuid.uuid4().hex
    payload = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; "
               f"filename=\"{archive_name}\"\r\nContent-Type: application/octet-stream\r\n\r\n").encode()
    payload += open(a.app_archive, "rb").read() + f"\r\n--{boundary}--\r\n".encode()
    st, r = call(base, "POST", f"/v3/files/ops/{a.exec_system}/apps/{archive_name}", token,
                 raw=payload, ctype=f"multipart/form-data; boundary={boundary}")
    if st != 200:
        sys.exit(f"upload app archive: HTTP {st}: {r}")

    app = {
        "id": a.app_id, "version": a.app_version,
        "description": "Runs HTCondor jobs submitted through tapis_gahp",
        "runtime": "ZIP", "jobType": "BATCH", "strictFileInputs": False,
        "containerImage": f"tapis://{a.exec_system}/apps/{archive_name}",
        "jobAttributes": {"execSystemId": a.exec_system},
    }
    st, r = call(base, "POST", "/v3/apps", token, body=app)
    if st not in (200, 201, 409):
        sys.exit(f"create app: HTTP {st}: {r}")
    print(f"app {a.app_id} {a.app_version}: HTTP {st}")


if __name__ == "__main__":
    main()
