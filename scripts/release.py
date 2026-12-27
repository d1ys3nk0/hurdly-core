"""Build Hurdly release archives from HEAD, independent of worktree edits."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile

TARGETS = ("linux-amd64", "linux-arm64", "darwin-amd64", "darwin-arm64", "windows-amd64")
TAGS = "with_quic,with_utls"


def output(*args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def notices(app, dest, env):
    dest.mkdir()
    goroot = Path(output("go", "env", "GOROOT", cwd=app, env=env))
    license_path = goroot / "LICENSE"
    if goroot.name == "libexec" and not license_path.exists():
        license_path = goroot.parent / "LICENSE"
    shutil.copy(license_path, dest / "Go-LICENSE")
    modules = output("go", "list", "-mod=readonly", "-deps", "-tags", TAGS, "-f",
                     "{{with .Module}}{{if not .Main}}{{.Path}}@{{.Version}} {{.Dir}}{{end}}{{end}}",
                     "./cmd/hurdly", cwd=app, env=env)
    linked = set()
    for line in sorted(set(modules.splitlines()) - {""}):
        name, path = line.split(" ", 1)
        linked.add(name.split("@")[0])
        folder = dest / name
        folder.mkdir(parents=True)
        for file in Path(path).iterdir():
            if file.is_file() and file.name.lower().startswith(
                    ("license", "licence", "notice", "copying", "copyright", "authors", "patents")):
                shutil.copy(file, folder)
        if not any(folder.iterdir()):
            raise RuntimeError(f"No notices for {name}")

    return linked


def vendor_sources(app, env, linked):
    # Go vendors optional build tags too, including unrelated native libraries.
    vendor = app / "vendor"
    subprocess.run(["go", "mod", "vendor"], cwd=app, env=env, check=True)
    if not linked:
        return
    for folder in vendor.glob("**/*"):
        if not folder.is_dir():
            continue
        name = folder.relative_to(vendor).as_posix()
        if not any(name == mod or name.startswith(mod + "/") or
                   mod.startswith(name + "/") for mod in linked):
            shutil.rmtree(folder)


def archive(path, root):
    with tarfile.open(path, "w:gz", compresslevel=5) as tar:
        for entry in sorted(root.iterdir()):
            tar.add(entry, arcname=entry.name)


def image_context(source, work, dest):
    dest.mkdir()
    for arch in ("amd64", "arm64"):
        shutil.copytree(work / f"linux-{arch}", dest / arch)
    shutil.copy(source / "app/examples/docker-gateway.json", dest / "gateway.json")
    (dest / "Dockerfile").write_text("""FROM --platform=$BUILDPLATFORM golang:1.26.0 AS certs
FROM scratch
ARG TARGETARCH
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY ${TARGETARCH}/ /
COPY gateway.json /etc/hurdly/gateway.json
USER 65532:65532
ENTRYPOINT ["/hurdly"]
CMD ["run", "/etc/hurdly/gateway.json"]
""")


def build(version, out, work, image):
    revision = output("git", "rev-parse", "HEAD")
    source = work / "source"
    source.mkdir()
    subprocess.run(["git", "archive", "-o", work / "tree.tar", revision], check=True)
    with tarfile.open(work / "tree.tar") as tar:
        tar.extractall(source, filter="data")
    (source / "REVISION").write_text(revision + "\n")
    app = source / "app"
    env = dict(os.environ, CGO_ENABLED="0", GOWORK="off", GOFLAGS="")
    linked = set()
    for target in TARGETS:
        env["GOOS"], env["GOARCH"] = target.split("-")
        bundle = work / target
        bundle.mkdir()
        shutil.copy(source / "LICENSE", bundle)
        shutil.copy(source / "REVISION", bundle)
        linked.update(notices(app, bundle / "notices", env))
    vendor_sources(app, env, linked)
    archive(out / f"hurdly-{version}-source.tar.gz", source)
    for target in TARGETS:
        env["GOOS"], env["GOARCH"] = target.split("-")
        bundle = work / target
        binary = "hurdly.exe" if env["GOOS"] == "windows" else "hurdly"
        subprocess.run(["go", "build", "-mod=vendor", "-trimpath", "-tags", TAGS,
                        "-ldflags", f"-s -w -X main.version={version}",
                        "-o", bundle / binary, "./cmd/hurdly"], cwd=app, env=env, check=True)
        archive(out / f"hurdly-{version}-{target}.tar.gz", bundle)
    if image:
        image_context(source, work, image)
    with (out / "SHA256SUMS").open("x") as sums:
        for path in sorted(out.glob("*.tar.gz")):
            with path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            print(digest, path.name, sep="  ", file=sums)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("output", type=Path)
    parser.add_argument("--image-context", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"v(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}", args.version):
        parser.error("expected vMAJOR.MINOR.PATCH")
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        build(args.version, args.output.resolve(), Path(tmp), args.image_context)
