"""Static FTB-031 hygiene gates; real clean install/build checks are separate."""

from pathlib import Path
import re
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
DIRECT_PINS = {
    "fastapi": "0.168.0", "httpx": "0.29.0",
    "pytest": "9.2.0", "uvicorn": "0.56.0",
}
# Names independently derived from C0 dependency metadata (no extras).
COMMON_CLOSURE = {
    "annotated-doc", "annotated-types", "anyio", "certifi", "click",
    "fastapi", "h11", "httpcore", "httpx", "idna", "iniconfig",
    "opentelemetry-api", "packaging", "pluggy", "pydantic", "pydantic-core",
    "pygments", "pytest", "starlette", "typing-extensions",
    "typing-inspection", "uvicorn",
}
BASE_DIGEST = "c0f2c86bffc717a7b42cb53ff6022ff5f51f25f355ef496fca4b06b316e78fcd"
PIN = re.compile(r"([a-z0-9]+(?:-[a-z0-9]+)*)==([0-9]+(?:\.[0-9]+)+)")


def read_pins(text):
    """The release uses canonical names and concrete final numeric versions."""
    result = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = PIN.fullmatch(line)
        if not match:
            raise ValueError(f"Not a canonical exact release pin: {line!r}")
        name, version = match.groups()
        if name in result:
            raise ValueError(f"Duplicate package pin: {name}")
        result[name] = version
    if not result:
        raise ValueError("Empty dependency set")
    return result


def validate_constraints(pins, expected_names):
    if set(pins) != expected_names:
        raise ValueError("Unexpected dependency closure")
    if any(pins.get(name) != version for name, version in DIRECT_PINS.items()):
        raise ValueError("Direct requirement changed")


class GitIgnoreTests(unittest.TestCase):
    def test_database_artifacts_ignored_and_real_source_visible(self):
        ignored = [
            f"{folder}node{suffix}{sidecar}"
            for folder in ("", "local/nested/")
            for suffix in (".db", ".sqlite", ".sqlite3")
            for sidecar in ("", "-wal", "-shm", "-journal")
        ]
        visible = [
            "src/node.py", "src/example.py", "tests/unit/test_release_hygiene.py",
            "README.md", "requirements.txt", "constraints-windows.txt",
            "constraints-linux.txt", "Dockerfile", "docker-compose.yml",
            "docker-compose.five.yml", "docs/example.log", "docs/assets.zip",
            "src/database.sqlite.py", "docs/db-journal.md",
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / ".gitignore").write_bytes((ROOT / ".gitignore").read_bytes())
            self.git(root, "init", "--quiet")
            self.assertEqual(self.ignored(root, ignored), set(ignored))
            self.assertEqual(self.ignored(root, visible), set())

    def test_ignore_does_not_remove_tracked_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / ".gitignore").write_bytes((ROOT / ".gitignore").read_bytes())
            self.git(root, "init", "--quiet")
            (root / "fixture.sqlite3-wal").write_text("disposable fixture")
            self.git(root, "add", "-f", "fixture.sqlite3-wal")
            result = self.git(root, "check-ignore", "fixture.sqlite3-wal", allowed=(1,))
            self.assertEqual(result.stdout, "")
            self.assertEqual(self.ignored(root, ["fixture.sqlite3-wal"]),
                             {"fixture.sqlite3-wal"})
            self.assertEqual(self.git(root, "ls-files").stdout.strip(), "fixture.sqlite3-wal")

    @staticmethod
    def git(root, *args, allowed=(0,)):
        # An empty repository-local excludes file avoids relying on a user's
        # global ignore patterns. Never touch the real project index or DB.
        result = subprocess.run(
            ["git", "-c", "core.excludesFile=.git/ftb-empty-excludes", *args],
            cwd=root, capture_output=True, text=True, timeout=15,
        )
        if result.returncode not in allowed:
            raise AssertionError(f"Git failed: {args!r}: {result.stderr}")
        return result

    def ignored(self, root, paths):
        output = self.git(root, "check-ignore", "--no-index", "--", *paths,
                          allowed=(0, 1)).stdout
        return set(output.splitlines())


class ReleasePinsTests(unittest.TestCase):
    def test_direct_requirements_unchanged(self):
        self.assertEqual(read_pins((ROOT / "requirements.txt").read_text()), DIRECT_PINS)

    def test_windows_constraints(self):
        pins = read_pins((ROOT / "constraints-windows.txt").read_text())
        validate_constraints(pins, COMMON_CLOSURE | {"colorama"})
        self.assertEqual(pins["colorama"], "0.4.6")

    def test_linux_constraints(self):
        pins = read_pins((ROOT / "constraints-linux.txt").read_text())
        validate_constraints(pins, COMMON_CLOSURE)

    def test_platform_specific_observed_versions(self):
        win = read_pins((ROOT / "constraints-windows.txt").read_text())
        linux = read_pins((ROOT / "constraints-linux.txt").read_text())
        differences = {name: (win[name], linux[name])
                       for name in COMMON_CLOSURE if win[name] != linux[name]}
        self.assertEqual(differences, {
            "annotated-types": ("0.8.0", "0.9.0"),
            "opentelemetry-api": ("1.46.1", "1.46.2"),
            "pygments": ("2.21.0", "2.21.1"),
            "starlette": ("1.10.0", "1.11.2"),
        })

    def test_reject_inexact_duplicate_or_uncontrolled_inputs(self):
        for text in ("", "# empty\n", "fastapi", "fastapi>=1.2",
                     "fastapi==1.*", "fastapi==1.2\nfastapi==1.2",
                     "fastapi==1.2\nfastapi==1.3", "FastAPI==1.2",
                     "pydantic_core==1.2", "-e .", "git+https://example.invalid/repo",
                     "fastapi @ https://example.invalid/item",
                     "fastapi==1.2; sys_platform=='win32'", "--extra-index-url x",
                     "-r requirements.txt", "fastapi==1.2 --hash=sha256:123"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                read_pins(text)

    def test_reject_missing_extra_or_changed_direct_pin(self):
        pins = read_pins((ROOT / "constraints-linux.txt").read_text())
        for bad in ({k: v for k, v in pins.items() if k != "h11"},
                    {**pins, "unrelated": "1.0"},
                    {**pins, "fastapi": "0.1.0"}):
            with self.subTest(pins=bad), self.assertRaises(ValueError):
                validate_constraints(bad, COMMON_CLOSURE)


class ContainerConfigTests(unittest.TestCase):
    def test_digest_and_preserved_dockerfile_runtime(self):
        text = (ROOT / "Dockerfile").read_text()
        lines = [" ".join(line.split()) for line in text.replace("\\\n", " ").splitlines()
                 if line.strip() and not line.lstrip().startswith("#")]
        self.assertEqual(lines, [
            f"FROM python:3.12-slim@sha256:{BASE_DIGEST}",
            "ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1",
            "WORKDIR /app",
            "COPY requirements.txt constraints-linux.txt ./",
            "RUN python -m pip install --no-cache-dir -r requirements.txt -c constraints-linux.txt",
            "COPY src/ ./src/",
            "RUN mkdir -p /data && chown 10001:10001 /data",
            "USER 10001:10001",
            "EXPOSE 8000",
            'CMD ["python", "-m", "uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]',
        ])

    def test_docker_context_deny_by_default_and_excludes(self):
        rules = [line.strip() for line in (ROOT / ".dockerignore").read_text().splitlines()
                 if line.strip() and not line.lstrip().startswith("#")]
        self.assertEqual(rules[:5], ["**", "!requirements.txt", "!constraints-linux.txt",
                                     "!src", "!src/**"])
        self.assertEqual(set(rules[5:]), {
            "**/.git", "**/.venv", "**/venv", "**/__pycache__", "**/.pytest_cache",
            "**/.mypy_cache", "**/.ruff_cache", "**/*.py[cod]", "**/.coverage*",
            "**/.env", "**/.env.*", "**/*.db", "**/*.sqlite", "**/*.sqlite3",
            "**/*-wal", "**/*-shm", "**/*-journal", "**/data", "**/node-data",
            "**/backup", "**/backups", "**/tmp", "**/temp", "**/*.bak", "**/*.old",
            "**/*.tmp", "**/*.log", "**/*.zip", "**/*.tar", "**/*.gz", "**/*.7z",
            "**/*.patch", "**/*.diff",
        })
        self.assertEqual(len(rules), len(set(rules)))

    def test_readme_uses_constraints_and_correct_image_assertion(self):
        text = (ROOT / "README.md").read_text()
        self.assertIn("python -m pip install -r requirements.txt -c constraints-windows.txt", text)
        self.assertNotIn("python -m pip install --upgrade pip", text)
        self.assertNotIn("python -m pip install -r requirements.txt\n", text)
        self.assertIn("{'requirements.txt','constraints-linux.txt','src'}", text)
        self.assertIn("FTB-032", text)
        self.assertIn("python -m client --help", text)


if __name__ == "__main__":
    unittest.main()
