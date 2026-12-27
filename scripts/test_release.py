"""Exercise the release command against a tiny synthetic module."""
import hashlib
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest


class ReleaseTest(unittest.TestCase):
    def test_release_from_committed_sources(self):
        script = Path(__file__).with_name("release.py").resolve()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cmd = root / "app/cmd/hurdly"
            cmd.mkdir(parents=True)
            (root / "app/examples").mkdir()
            (root / "app/examples/docker-gateway.json").write_text("{}")
            (root / "LICENSE").write_text("fixture license")
            (root / "app/Dockerfile").write_text("canonical fixture Dockerfile")
            (root / "app/go.mod").write_text("module example.org/hurdly\n\ngo 1.26\n")
            main = cmd / "main.go"
            main.write_text('package main\nimport "fmt"\nvar version="dev"\nfunc main(){fmt.Println(version)}')
            for args in (["init", "-q"], ["add", "app", "LICENSE"],
                         ["-c", "user.name=Test", "-c", "user.email=test@example.org",
                          "commit", "-qm", "Fixture"]):
                subprocess.run(["git", *args], cwd=root, check=True)
            main.write_text("invalid uncommitted code")
            out = root / "output"
            subprocess.run([sys.executable, script, "v1.2.3", out, "--image-context", root / "image"], cwd=root, check=True)
            for arch in ("amd64", "arm64"):
                with tarfile.open(out / f"hurdly-v1.2.3-linux-{arch}.tar.gz") as archive:
                    self.assertEqual(archive.extractfile("hurdly").read(),
                                     (root / "image" / arch / "hurdly").read_bytes())
            self.assertEqual((root / "image/examples/docker-gateway.json").read_text(), "{}")
            self.assertEqual("canonical fixture Dockerfile", (root / "image/Dockerfile").read_text())
            lines = (out / "SHA256SUMS").read_text().splitlines()
            self.assertEqual(len(lines), 6)
            for line in lines:
                digest, name = line.split()
                self.assertEqual(hashlib.sha256((out / name).read_bytes()).hexdigest(), digest)
            with tarfile.open(out / "hurdly-v1.2.3-source.tar.gz") as archive:
                self.assertIn("app/cmd/hurdly/main.go", archive.getnames())
            target = subprocess.check_output(["go", "env", "GOOS", "GOARCH"], text=True).split()
            with tarfile.open(out / ("hurdly-v1.2.3-" + "-".join(target) + ".tar.gz")) as archive:
                self.assertIn("LICENSE", archive.getnames())
                archive.extract("hurdly", root, filter="data")
            self.assertEqual(subprocess.check_output([root / "hurdly", "version"], text=True), "v1.2.3\n")
