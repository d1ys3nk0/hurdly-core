# Hurdly

Hurdly is an independent proxy gateway and VPN project. The initial scaffold contains a version command; gateway and VPN functionality are not implemented yet.

## Build and test

Install Go 1.26 or later and [Task](https://taskfile.dev/). The module lives in `app/` and has no Apple assets or external dependencies. From the repository root, run `task check`. To work in the application independently, run `task check` from `app/`. The resulting executable is `app/bin/hurdly`; run `app/bin/hurdly version` to inspect its version.

The Go 1.26 module floor is a conservative supported baseline for this scaffold, selected independently of the installed Go 1.27.5 toolchain. Future engine dependencies may require revisiting it.

## Identity and releases

The command is `hurdly`, the Go module is `github.com/d1ys3nk0/hurdly/app`, and the planned container image is `ghcr.io/d1ys3nk0/hurdly`. Future macOS integration must use its own Hurdly identifiers, credentials, and installation paths. Hurdly does not depend on SBM.

Releases use a single canonical `vMAJOR.MINOR.PATCH` version across components. Development builds report `dev`; release tooling must set the command's version consistently. No release automation is included in this scaffold.

## License and dependencies

Hurdly is licensed under the GNU General Public License, version 3. See [LICENSE](LICENSE), reproduced from the [GNU GPL v3 text](https://www.gnu.org/licenses/gpl-3.0.txt). No SBM material is reused. Before adding an engine or other dependency, review its license, attribution, source distribution obligations, and branding restrictions for compatibility with GPLv3 and Hurdly's distribution. Do not imply affiliation with another project.
