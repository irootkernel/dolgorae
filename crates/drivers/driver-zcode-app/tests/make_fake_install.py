#!/usr/bin/env python3
"""Creates an offline ZCode installation for tests: make_fake_install.py <directory> <fake key>

<directory>/ZCode.app   fake bundle whose executable runs fake_zcode_app.py
<directory>/home        HOME with a Z.AI Individual Coding Plan login that stores <fake key>

The bundle is not signed, so the real signature check refuses it.
"""

import json
import pathlib
import sys

PLAN_PROVIDER = "account:zai-individual-coding-plan"
ENTRY = "account-provider:coding-plan:{}:account:{}:api-key"

# Reduced copy of the provider catalog: one usage-billed provider and the Coding Plan.
CATALOG = {
    "schemaVersion": 1,
    "revision": 53,
    "config": {
        "providerConfigRules": {
            "providerRules": [
                {"providerId": "zai-api", "config": {"builtinModelIds": ["GLM-5.4"]}},
                {
                    "providerId": PLAN_PROVIDER,
                    "config": {"builtinModelIds": ["GLM-5.4", "GLM-5.3", "GLM-5.3-Flash"]},
                },
            ]
        }
    },
}


def write(path, text, mode=0o644):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(mode)


def main():
    root, key = pathlib.Path(sys.argv[1]), sys.argv[2]
    fake = pathlib.Path(__file__).resolve().with_name("fake_zcode_app.py")

    contents = root / "ZCode.app" / "Contents"
    write(
        contents / "MacOS" / "ZCode",
        f"#!/bin/sh\nFAKE_ZCODE_EXECUTABLE=\"$0\" exec python3 '{fake}' \"$@\"\n",
        0o755,
    )
    write(contents / "Resources" / "glm" / "zcode.cjs", "// fake zcode.cjs\n")
    write(
        contents / "Resources" / "config" / "provider" / "zcode-builtin.json",
        json.dumps(CATALOG),
    )
    write(
        contents
        / "Resources"
        / "app.asar.unpacked"
        / "node_modules"
        / "@napi-rs"
        / "keyring-darwin-arm64"
        / "keyring.darwin-arm64.node",
        "// fake keyring.darwin-arm64.node\n",
    )

    state = root / "home" / ".zcode" / "v2"
    settings = {
        "providerFamilyDomain": "zai",
        "providerFamilyConnectionSelections": {"zai": {"kind": "individual-coding-plan"}},
        "theme": "dark",
    }
    credentials = {
        "oauth:zai:access-token": "unrelated-token",
        ENTRY.format("account:zai-team-coding-plan", "me%40example.com"): "unrelated-team-key",
        ENTRY.format(PLAN_PROVIDER, "me%40example.com"): key,
    }
    write(state / "setting.json", json.dumps(settings), 0o600)
    write(state / "credentials.json", json.dumps(credentials), 0o600)


main()
