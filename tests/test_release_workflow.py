"""Exercise release guards and shell steps offline; nothing is published."""

import json
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
import yaml

WORKFLOW = Path(__file__).parents[1] / ".github/workflows/release.yml"
IMAGE = "ghcr.io/example/streamcast"
SHA = "c" * 40


def _workflow():
    # BaseLoader keeps Actions' `on` key a string rather than a YAML 1.1 bool.
    return yaml.load(WORKFLOW.read_text(), Loader=yaml.BaseLoader)


def _step(job, name):
    return next(s for s in _workflow()["jobs"][job]["steps"] if s.get("name") == name)


def _run(tmp_path, job, name, responses, tag="v0.30.0"):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "python3").symlink_to(sys.executable)
    calls = tmp_path / "calls.jsonl"
    calls.touch()
    for tool, answers in responses.items():
        executable = bin_dir / tool
        executable.write_text(
            f"#!{sys.executable}\n"
            "import json\nimport sys\nfrom pathlib import Path\n\n"
            f"with Path({str(calls)!r}).open('a') as trace:\n"
            "    trace.write(json.dumps(sys.argv) + '\\n')\n\n"
            f"for prefix, output, code in {answers!r}:\n"
            "    if sys.argv[1:1 + len(prefix)] == prefix:\n"
            "        print(output, end='')\n"
            "        sys.exit(code)\n\n"
            "raise SystemExit('unexpected tool invocation')\n"
        )
        executable.chmod(0o755)

    result = subprocess.run(
        ["bash", "-euo", "pipefail", "-c", _step(job, name)["run"]],
        cwd=tmp_path,
        env={
            "PATH": f"{bin_dir}:/usr/bin:/bin",
            "GITHUB_REF_NAME": tag,
            "GITHUB_SHA": SHA,
            "IMAGE": IMAGE,
            "CHART_REGISTRY": "oci://ghcr.io/example/charts",
            "GHCR_USER": "test-publisher",
            "GHCR_TOKEN": "test-only-token",
        },
        capture_output=True,
        text=True,
        timeout=5,
    )
    trace = [json.loads(line) for line in calls.read_text().splitlines()]
    return result, [(Path(args[0]).name, args[1:]) for args in trace]


@pytest.mark.parametrize(
    ("root", "client", "watch", "pin", "watch_pin", "success"),
    [
        ("0.33.0", "0.33.0", "0.33.0", "==0.33.0", "==0.33.0", True),
        ("0.32.0", "0.33.0", "0.33.0", "==0.33.0", "==0.33.0", False),
        ("0.33.0", "0.32.0", "0.33.0", "==0.33.0", "==0.33.0", False),
        ("0.33.0", "0.33.0", "0.32.0", "==0.33.0", "==0.33.0", False),
        ("0.33.0", "0.33.0", "0.33.0", "==0.32.0", "==0.33.0", False),
        ("0.33.0", "0.33.0", "0.33.0", ">=0.33.0", "==0.33.0", False),
        ("0.33.0", "0.33.0", "0.33.0", "==0.33.0", "==0.32.0", False),
        ("0.33.0", "0.33.0", "0.33.0", "==0.33.0", ">=0.33.0", False),
    ],
)
def test_every_version_and_pin_must_match_the_tag(
    tmp_path, root, client, watch, pin, watch_pin, success
):
    name = "Tag matches every packaged version and client pin"
    steps = _workflow()["jobs"]["build"]["steps"]
    assert steps.index(_step("build", name)) < steps.index(_step("build", "Build"))
    (tmp_path / "pyproject.toml").write_text(
        f'[project]\ndependencies = ["streamcast-client{pin}"]\n'
    )
    (tmp_path / "watch").mkdir()
    (tmp_path / "watch/pyproject.toml").write_text(
        f'[project]\ndependencies = ["streamcast-client{watch_pin}"]\n'
    )
    result, _ = _run(
        tmp_path,
        "build",
        name,
        {
            "uv": [
                (["version", "--short", "--package", "streamcast-client"], client, 0),
                (["version", "--short", "--package", "streamcast-watch"], watch, 0),
                (["version", "--short"], root, 0),
            ]
        },
        tag="v0.33.0",
    )
    assert (result.returncode == 0) == success, result.stderr


@pytest.mark.parametrize(
    ("path", "stale"),
    [
        ("README.md", "ghcr.io/nhobin219/streamcast-watch:9.8.6"),
        ("client/README.md", "ghcr.io/nhobin219/streamcast-watch:9.8.6"),
        ("docs/API.md", "ghcr.io/nhobin219/streamcast-watch:9.8.6"),
        ("watch/README.md", "ghcr.io/nhobin219/streamcast-watch:9.8.6"),
        ("watch/README.md", "streamcast-watch==9.8.6"),
        ("watch/README.md", "streamcast-watch[aws]==9.8.6"),
        ("charts/streamcast/README.md", 'tag: "9.8.6"'),
    ],
)
@pytest.mark.parametrize("broken", [False, True])
def test_documented_versions_must_match_the_tag(tmp_path, path, stale, broken):
    name = "Documented install and image versions match the tag"
    steps = _workflow()["jobs"]["build"]["steps"]
    assert steps.index(_step("build", name)) < steps.index(_step("build", "Build"))
    root = WORKFLOW.parents[2]
    version = tomllib.loads((root / "pyproject.toml").read_text())["project"]["version"]
    paths = (
        "README.md",
        "client/README.md",
        "docs/API.md",
        "watch/README.md",
        "charts/streamcast/README.md",
    )
    for relative in paths:
        target = tmp_path / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text((root / relative).read_text().replace(version, "9.8.7"))

    if broken:
        # Leave valid examples present: every concrete version must match.
        target = tmp_path / path
        target.write_text(target.read_text() + "\n" + stale + "\n")

    result, _ = _run(tmp_path, "build", name, {}, tag="v9.8.7")
    assert (result.returncode == 0) != broken, result.stderr
    if broken:
        assert path in result.stderr


BOTH = (
    "streamcast-client = { workspace = true }\nstreamcast-watch = { workspace = true }"
)


@pytest.mark.parametrize(
    ("sources", "client_sources", "watch_sources", "success"),
    [
        (BOTH, "", "", True),
        (f'{BOTH}\nlitelink = {{ path = "../litelink" }}', "", "", False),
        (
            f'{BOTH}\nlitelink = {{ git = "https://example.com/litelink" }}',
            "",
            "",
            False,
        ),
        (
            'streamcast-client = { path = "client" }\n'
            "streamcast-watch = { workspace = true }",
            "",
            "",
            False,
        ),
        (
            "streamcast-client = { workspace = true }\n"
            'streamcast-watch = { path = "watch" }',
            "",
            "",
            False,
        ),
        (
            "streamcast-client = { workspace = true, editable = true }\n"
            "streamcast-watch = { workspace = true }",
            "",
            "",
            False,
        ),
        ("streamcast-client = { workspace = true }", "", "", False),
        ("", "", "", False),
        (BOTH, 'msgspec = { path = "../msgspec" }', "", False),
        (BOTH, "", 'pyyaml = { path = "../pyyaml" }', False),
    ],
)
def test_only_the_workspace_sources_are_allowed(
    tmp_path, sources, client_sources, watch_sources, success
):
    name = "Only the workspace sources are allowed"
    steps = _workflow()["jobs"]["build"]["steps"]
    assert steps.index(_step("build", name)) < steps.index(_step("build", "Build"))
    (tmp_path / "pyproject.toml").write_text(f"[tool.uv.sources]\n{sources}\n")
    (tmp_path / "client").mkdir()
    (tmp_path / "client/pyproject.toml").write_text(
        f"[tool.uv.sources]\n{client_sources}\n"
    )
    (tmp_path / "watch").mkdir()
    (tmp_path / "watch/pyproject.toml").write_text(
        f"[tool.uv.sources]\n{watch_sources}\n"
    )
    result, _ = _run(tmp_path, "build", name, {})
    assert (result.returncode == 0) == success, result.stderr


@pytest.mark.parametrize(
    "command",
    ["cold/bin/streamcast-watch --help", "cold/bin/streamcast-watch spec --stream x"],
)
def test_smoke_exercises_the_installed_watch(command):
    script = _step("smoke", "Serve and replay on a cold box")["run"]
    assert command in script.splitlines()


def test_the_client_publishes_before_streamcast(tmp_path):
    jobs = _workflow()["jobs"]
    assert jobs["smoke"]["needs"] == "build"
    assert jobs["publish"]["needs"] == "smoke"
    steps = jobs["publish"]["steps"]
    uploads = [s for s in steps if "pypi-publish" in s.get("uses", "")]
    assert [s["name"] for s in uploads] == [
        "Publish streamcast-client",
        "Publish streamcast",
        "Publish streamcast-watch",
    ]
    staging = _step("publish", "Separate the distributions for ordered uploads")
    assert steps.index(staging) < steps.index(uploads[0])
    for step in [jobs["publish"], *steps]:
        assert "if" not in step
        assert "continue-on-error" not in step

    # Run the actual partition command on wheel and sdist names. All three
    # action inputs must point at disjoint, complete artifact sets.
    artifacts = {
        "packages/watch/": {
            "streamcast_watch-0.31.0-py3-none-any.whl",
            "streamcast_watch-0.31.0.tar.gz",
        },
        "packages/client/": {
            "streamcast_client-0.31.0-py3-none-any.whl",
            "streamcast_client-0.31.0.tar.gz",
        },
        "packages/streamcast/": {
            "streamcast-0.31.0-py3-none-any.whl",
            "streamcast-0.31.0.tar.gz",
        },
    }
    (tmp_path / "dist").mkdir()
    for names in artifacts.values():
        for name in names:
            (tmp_path / "dist" / name).touch()

    result, _ = _run(tmp_path, "publish", staging["name"], {})
    assert result.returncode == 0, result.stderr
    for upload, directory in zip(
        uploads,
        ("packages/client/", "packages/streamcast/", "packages/watch/"),
        strict=True,
    ):
        assert upload["with"] == {
            "packages-dir": directory,
            "skip-existing": "true",
        }
        assert {p.name for p in (tmp_path / directory).iterdir()} == artifacts[
            directory
        ]

    assert not list((tmp_path / "dist").iterdir())


def test_publication_keeps_the_tag_and_approval_gates():
    workflow = _workflow()
    assert workflow["on"] == {"push": {"tags": ["v*"]}}
    assert workflow["permissions"] == {"contents": "read"}
    jobs = workflow["jobs"]
    assert jobs["publish"]["environment"]["name"] == "pypi"
    assert jobs["ghcr-build"]["needs"] == "publish"
    assert jobs["ghcr-image"]["needs"] == "ghcr-build"
    assert jobs["ghcr-watch-build"]["needs"] == "publish"
    assert jobs["ghcr-watch-image"]["needs"] == "ghcr-watch-build"
    assert jobs["publish"]["permissions"] == {"id-token": "write"}
    assert jobs["ghcr-chart"]["needs"] == "publish"
    assert jobs["ghcr-latest"]["needs"] == ["ghcr-image", "github-release"]
    assert jobs["ghcr-latest"]["concurrency"] == {
        "group": "ghcr-latest",
        "cancel-in-progress": "false",
    }
    for name in (
        "ghcr-build",
        "ghcr-image",
        "ghcr-watch-build",
        "ghcr-watch-image",
        "ghcr-chart",
        "ghcr-latest",
    ):
        assert jobs[name]["permissions"]["packages"] == "write"
        assert "if" not in jobs[name]  # A failed dependency cannot be bypassed.
        if name != "ghcr-latest":
            assert "concurrency" not in jobs[name]


@pytest.mark.parametrize("prefix, suffix", [("ghcr", ""), ("ghcr-watch", "-watch")])
def test_native_architectures_publish_by_digest(prefix, suffix):
    job = _workflow()["jobs"][f"{prefix}-build"]
    assert job["env"]["IMAGE"] == "ghcr.io/${{ github.repository }}" + suffix
    assert job["strategy"]["matrix"]["include"] == [
        {"arch": "amd64", "runner": "ubuntu-24.04"},
        {"arch": "arm64", "runner": "ubuntu-24.04-arm"},
    ]
    build = next(s for s in job["steps"] if s.get("id") == "build")
    assert build["with"]["platforms"] == "linux/${{ matrix.arch }}"
    assert build["with"]["file"] == (
        "docker/watch.Dockerfile" if suffix else "docker/Dockerfile"
    )
    assert build["uses"] == "docker/build-push-action@v6"
    assert "provenance" not in build["with"]  # Same BuildKit default for both images.
    assert build["with"]["outputs"] == (
        "type=image,name=${{ env.IMAGE }},"
        "push-by-digest=true,name-canonical=true,push=true"
    )
    upload = next(s for s in job["steps"] if "upload-artifact" in s.get("uses", ""))
    assert (
        upload["with"]["name"]
        == ("watch-" if suffix else "") + "image-digest-${{ matrix.arch }}"
    )
    assert upload["with"]["retention-days"] == "1"
    merge = _workflow()["jobs"][f"{prefix}-image"]
    assert merge["env"]["IMAGE"] == "ghcr.io/${{ github.repository }}" + suffix
    download = merge["steps"][0]
    assert download["with"] == {
        "pattern": ("watch-" if suffix else "") + "image-digest-*",
        "path": "digests",
        "merge-multiple": "true",
    }


@pytest.mark.parametrize(
    "hashes", [("a" * 64, "b" * 64), ("a" * 64,), ("bad", "b" * 64)]
)
@pytest.mark.parametrize("job", ["ghcr-image", "ghcr-watch-image"])
def test_merge_requires_two_digests_and_tags_the_same_manifest(tmp_path, hashes, job):
    (tmp_path / "digests").mkdir()
    for digest in hashes:
        (tmp_path / "digests" / digest).touch()

    # Create a trace even when validation refuses before docker is called.
    (tmp_path / "calls.jsonl").touch()
    result, calls = _run(
        tmp_path,
        job,
        "Merge release digests",
        {"docker": [(["buildx", "imagetools", "create"], "", 0)]},
    )
    if hashes != ("a" * 64, "b" * 64):
        assert result.returncode != 0
        assert not calls
        return

    assert result.returncode == 0, result.stderr
    assert calls == [
        (
            "docker",
            [
                "buildx",
                "imagetools",
                "create",
                "--tag",
                f"{IMAGE}:0.30.0",
                "--tag",
                f"{IMAGE}:{SHA}",
                f"{IMAGE}@sha256:{hashes[0]}",
                f"{IMAGE}@sha256:{hashes[1]}",
            ],
        )
    ]


@pytest.mark.parametrize(
    ("tag", "tags", "promote"),
    [
        ("v0.30.0", "v0.9.0\nv0.30.0\nv0.30.1rc1\n", True),
        ("v0.9.0", "v0.9.0\nv0.30.0\n", False),
        ("v0.30.1rc1", "v0.30.0\nv0.30.1rc1\n", False),
        ("v0.30.1rc1", "v0.30.1rc1\n", False),
    ],
)
def test_latest_never_moves_backwards_or_to_a_prerelease(tmp_path, tag, tags, promote):
    result, calls = _run(
        tmp_path,
        "ghcr-latest",
        "Promote latest only for the newest stable tag",
        {
            "git": [
                (["fetch", "--force", "--tags", "origin"], "", 0),
                (["tag", "--list", "v*"], tags, 0),
            ],
            "docker": [(["buildx", "imagetools", "create"], "", 0)],
        },
        tag,
    )
    assert result.returncode == 0, result.stderr
    assert calls[0] == ("git", ["fetch", "--force", "--tags", "origin"])
    pushes = [args for tool, args in calls if tool == "docker"]
    assert pushes == (
        [
            [
                "buildx",
                "imagetools",
                "create",
                "--tag",
                f"{IMAGE}:latest",
                f"{IMAGE}:{tag[1:]}",
            ]
        ]
        if promote
        else []
    )


@pytest.mark.parametrize(
    ("version", "app_version", "lint_code", "success"),
    [
        ("0.30.0", "0.30.0", 0, True),
        ("0.29.1", "0.30.0", 0, False),
        ("0.30.0", "0.29.1", 0, False),
        ("0.30.0", "0.30.0", 1, False),
    ],
)
def test_chart_requires_matching_versions_and_lint(
    tmp_path, version, app_version, lint_code, success
):
    metadata = f'version: {version}\nappVersion: "{app_version}"\n'
    result, calls = _run(
        tmp_path,
        "ghcr-chart",
        "Package the matching release chart",
        {
            "helm": [
                (["show", "chart", "charts/streamcast"], metadata, 0),
                (["lint", "charts/streamcast", "--strict"], "", lint_code),
                (
                    ["package", "charts/streamcast", "--destination", "chart-dist"],
                    "",
                    0,
                ),
            ]
        },
    )
    assert (result.returncode == 0) == success, result.stderr
    packages = [args for _, args in calls if args[0] == "package"]
    assert packages == (
        [["package", "charts/streamcast", "--destination", "chart-dist"]]
        if success
        else []
    )


def test_chart_push_uses_versioned_archive_and_password_stdin(tmp_path):
    result, calls = _run(
        tmp_path,
        "ghcr-chart",
        "Publish the chart",
        {"helm": [(["registry", "login"], "", 0), (["push"], "", 0)]},
    )
    assert result.returncode == 0, result.stderr
    assert calls == [
        (
            "helm",
            [
                "registry",
                "login",
                "ghcr.io",
                "--username",
                "test-publisher",
                "--password-stdin",
            ],
        ),
        (
            "helm",
            [
                "push",
                "chart-dist/streamcast-0.30.0.tgz",
                "oci://ghcr.io/example/charts",
            ],
        ),
    ]


# What `uv build` wrote to dist/ for each selection, measured on this workspace
# with uv 0.13.1 (`uv build --all-packages` and `--package NAME`, offline):
# every member's sdist and pure wheel, and uv's own `.gitignore` containing `*`
# in the output directory. The fake writes the same, so the steps after `Build`
# see what the real tool leaves; `test_the_guard_accepts_a_real_uv_build`
# runs the real tool and says when the fake has drifted from it.
_FAKE_UV = """\
import json, os, sys
from pathlib import Path

with Path(os.environ["CALLS"]).open("a") as trace:
    trace.write(json.dumps(["uv", *sys.argv[1:]]) + "\\n")

members = {
    "streamcast": "streamcast",
    "streamcast-client": "streamcast_client",
    "streamcast-watch": "streamcast_watch",
}
args = sys.argv[1:]
if args[:1] != ["build"]:
    raise SystemExit("unexpected uv invocation")
if "--all-packages" in args:
    chosen = list(members)
elif "--package" in args:
    chosen = [args[args.index("--package") + 1]]
else:
    chosen = ["streamcast"]
version = os.environ["GITHUB_REF_NAME"][1:]
Path("dist").mkdir(exist_ok=True)
Path("dist/.gitignore").write_text("*\\n")
for name in chosen:
    for suffix in (".tar.gz", "-py3-none-any.whl"):
        (Path("dist") / f"{members[name]}-{version}{suffix}").write_text("")
"""

_FAKE_GH = """\
import json, os, sys
from pathlib import Path

with Path(os.environ["CALLS"]).open("a") as trace:
    trace.write(json.dumps(["gh", *sys.argv[1:]]) + "\\n")
"""


def _steps_in_one_checkout(
    tmp_path, scripts, tag="v0.31.0", *, real_uv=False, checkout=None
):
    """Run several steps' scripts in order in one directory, as one job's
    checkout and its downloaded artifact; returns each result and the calls
    the fake `uv` (the real one, with `real_uv`) and `gh` received. The steps
    run in `checkout`, `tmp_path` unless given; the tools and the trace stay
    in `tmp_path`, outside a tree that is built."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "python3").symlink_to(sys.executable)
    tools = [("gh", _FAKE_GH)] if real_uv else [("uv", _FAKE_UV), ("gh", _FAKE_GH)]
    for tool, source in tools:
        (bin_dir / tool).write_text(f"#!{sys.executable}\n{source}")
        (bin_dir / tool).chmod(0o755)

    if real_uv:
        (bin_dir / "uv").symlink_to(shutil.which("uv") or "uv-is-not-installed")

    calls = tmp_path / "calls.jsonl"
    calls.touch()
    env = {
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "GITHUB_REF_NAME": tag,
        "CALLS": str(calls),
    }
    if real_uv:
        # uv builds from its bundled backend, so offline and with an empty cache.
        env |= {
            "UV_CACHE_DIR": str(tmp_path / "uv-cache"),
            "UV_OFFLINE": "1",
            "UV_PYTHON": sys.executable,
        }

    results = [
        subprocess.run(
            ["bash", "-euo", "pipefail", "-c", script],
            cwd=checkout or tmp_path,
            env=env,
            capture_output=True,
            text=True,
            timeout=60 if real_uv else 10,
        )
        for script in scripts
    ]
    return results, [json.loads(line) for line in calls.read_text().splitlines()]


GUARD = "The release carries exactly the three distributions"
RELEASED = [
    "dist/streamcast-0.31.0-py3-none-any.whl",
    "dist/streamcast-0.31.0.tar.gz",
    "dist/streamcast_client-0.31.0-py3-none-any.whl",
    "dist/streamcast_client-0.31.0.tar.gz",
    "dist/streamcast_watch-0.31.0-py3-none-any.whl",
    "dist/streamcast_watch-0.31.0.tar.gz",
]


def test_the_github_release_attaches_exactly_the_three_distributions(tmp_path):
    """Build, guard and attach exactly all three distributions' archives."""
    steps = _workflow()["jobs"]["build"]["steps"]
    names = [step.get("name") for step in steps]
    assert names.index("Build") < names.index(GUARD)
    assert names.index(GUARD) < next(
        i for i, s in enumerate(steps) if s.get("uses", "").startswith("actions/upload")
    )
    release = next(
        s
        for s in _workflow()["jobs"]["github-release"]["steps"]
        if "gh release create" in s.get("run", "")
    )
    results, calls = _steps_in_one_checkout(
        tmp_path,
        [_step("build", "Build")["run"], _step("build", GUARD)["run"], release["run"]],
    )
    assert calls[-1] == [
        "gh",
        "release",
        "create",
        "v0.31.0",
        *RELEASED,
        "--notes-file",
        "notes.md",
        "--verify-tag",
    ]
    assert [r.returncode for r in results] == [0, 0, 0], [r.stderr for r in results]
    assert all(call[0] == "uv" and "--all-packages" not in call for call in calls[:-1])


@pytest.mark.parametrize(
    ("files", "success"),
    [
        ([Path(f).name for f in RELEASED], True),
        (
            [
                *(Path(f).name for f in RELEASED),
                "unexpected-0.31.0-py3-none-any.whl",
            ],
            False,
        ),
        ([Path(f).name for f in RELEASED][1:], False),
        ([Path(f).name.replace("0.31.0", "0.30.3") for f in RELEASED], False),
        (
            [*(Path(f).name for f in RELEASED), "streamcast-0.31.0-cp311-abi3.whl"],
            False,
        ),
        ([*(Path(f).name for f in RELEASED), ".gitignore"], True),
        ([*(Path(f).name for f in RELEASED[:3]), ".gitignore"], False),
        ([*(Path(f).name for f in RELEASED), ".gitignore", ".DS_Store"], False),
        (
            [
                *(Path(f).name for f in RELEASED),
                ".gitignore",
                "unexpected-0.31.0.tar.gz",
            ],
            False,
        ),
    ],
    ids=[
        "exactly-three",
        "unexpected-wheel",
        "missing-one",
        "wrong-version",
        "extra-wheel",
        "uv-gitignore",
        "uv-gitignore-is-not-an-archive",
        "other-dotfile",
        "uv-gitignore-and-extra",
    ],
)
def test_the_dist_guard_refuses_anything_else(tmp_path, files, success):
    (tmp_path / "dist").mkdir()
    for name in files:
        (tmp_path / "dist" / name).write_text("")

    (result,), _ = _steps_in_one_checkout(tmp_path, [_step("build", GUARD)["run"]])
    assert (result.returncode == 0) == success, result.stderr


def test_the_guard_accepts_a_real_uv_build(tmp_path):
    """The build job's `Build` step, the guard and the GitHub release's
    `gh release create`, with the real `uv` in a copy of this checkout. uv
    writes its own `.gitignore` into dist/, which a fake uv once left out, and
    the guard that refused it would have stopped the next release before the
    upload. The tag is this tree's version, so the archives have the names the
    guard wants; the release attaches the six archives and not the bookkeeping."""
    root = WORKFLOW.parents[2]
    checkout = tmp_path / "checkout"
    tracked = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True
    ).stdout
    for name in filter(None, tracked.decode().split("\0")):
        if (root / name).is_file():
            (checkout / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(root / name, checkout / name)

    version = tomllib.loads((root / "pyproject.toml").read_text())["project"]["version"]
    release = next(
        s
        for s in _workflow()["jobs"]["github-release"]["steps"]
        if "gh release create" in s.get("run", "")
    )
    results, calls = _steps_in_one_checkout(
        tmp_path,
        [_step("build", "Build")["run"], _step("build", GUARD)["run"], release["run"]],
        tag=f"v{version}",
        real_uv=True,
        checkout=checkout,
    )
    assert [r.returncode for r in results] == [0, 0, 0], [r.stderr for r in results]
    assert (checkout / "dist/.gitignore").is_file(), (
        "uv no longer writes its .gitignore"
    )
    assert calls == [
        [
            "gh",
            "release",
            "create",
            f"v{version}",
            f"dist/streamcast-{version}-py3-none-any.whl",
            f"dist/streamcast-{version}.tar.gz",
            f"dist/streamcast_client-{version}-py3-none-any.whl",
            f"dist/streamcast_client-{version}.tar.gz",
            f"dist/streamcast_watch-{version}-py3-none-any.whl",
            f"dist/streamcast_watch-{version}.tar.gz",
            "--notes-file",
            "notes.md",
            "--verify-tag",
        ]
    ]


def test_every_workflow_pins_one_uv_version():
    """Every `setup-uv` step names one exact uv version, the same in all of
    them. Unpinned, the action installs the newest uv. uv 0.13.x builds with
    its bundled backend even outside the `uv_build>=0.9.0,<0.12` cap the three
    `pyproject.toml` files declare (it warns, in every green run), so 0.34.0
    and 0.34.1 were built by a backend newer than the cap says. uv 0.14.0
    enforces the cap instead: online it fetches `uv-build` 0.11.x from PyPI and
    builds, but offline, as the real-build test above runs, it cannot resolve
    it and fails, on an untouched tree. 0.13.16 is what main's last green runs
    and the v0.34.1 release used."""
    exact = re.compile(r"^\d+\.\d+\.\d+$")
    pins = set()
    paths = sorted([*WORKFLOW.parent.glob("*.yml"), *WORKFLOW.parent.glob("*.yaml")])
    for path in paths:
        workflow = yaml.load(path.read_text(), Loader=yaml.BaseLoader)
        for name, job in workflow["jobs"].items():
            for step in job.get("steps", []):
                if step.get("uses", "").startswith("astral-sh/setup-uv@"):
                    version = step.get("with", {}).get("version", "")
                    assert exact.match(version), (
                        f"{path.name} job {name} runs setup-uv without an exact "
                        f"version: {version!r}"
                    )
                    pins.add(version)

    assert len(pins) == 1, pins
