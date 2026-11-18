# Nebula LCA

Nebula LCA is a graph-based life cycle assessment framework built on top of the Tiangong 1.0 data foundation.

It combines:

- visual LCA modeling and editing
- process, flow, and model import
- balancing, normalization, and conservation support
- Partially terminated system (PTS) packaging for modular modeling and controlled publishing
- LCI and LCIA calculation workflows

Certified cross-database GHG conversion additionally requires a locally licensed mapping core configured with `NEBULA_CERTIFIED_GHG_MAPPING_PATH`. It is not bundled in current source or binaries. Missing assets return an explicit unavailable response; native climate requests still verify the core hash in their pinned method package. Historical commits may retain earlier data; this removal does not rewrite published history.

## Repository Structure

Public releases do not bundle commercial LCI databases or their vendor characterization tables, imported databases, backups or derived inventory caches. Users import authorized data separately. This applies to Git history, source archives, Docker images and desktop installers. Import support, independently authored identifier mappings and synthetic test fixtures remain distinct from database content. Review archive contents and the final package inventory before release; ignore rules alone are insufficient.

- `nebula-lca-web`: frontend modeling and result interface
- `nebula-lca-api`: backend validation, model management, and orchestration
- `nebula-lca-solver`: matrix construction and LCI/LCIA computation service
- `nebula-lca-desktop`: standalone Windows desktop packaging
- `deploy`: deployment-related files

## JavaScript Development

The Web and desktop projects use pnpm 10.27.0 with independent lockfiles. Install this version with `npm install --global pnpm@10.27.0`, then run `pnpm install --frozen-lockfile` in both `nebula-lca-web` and `nebula-lca-desktop`. Keep each project's `pnpm-lock.yaml`; do not generate a second npm lockfile. Configure shared storage on the development machine rather than committing local drive paths.

In `nebula-lca-web`, run `pnpm run test:run --maxWorkers=2` and `pnpm run build`. In `nebula-lca-desktop`, `pnpm run build` compiles the Electron code, while `pnpm run build:web` builds and copies the sibling Web project. Full desktop commands remain `pnpm run desktop:build`, `pnpm run desktop:smoke`, and `pnpm run desktop:dist`; these also depend on the separately configured Python/API packaging environment. Changing the Node package manager does not migrate Python environments or application data.

## Core Capabilities

- Visual modeling for processes, flows, products, and markets
- Model import from Tiangong assets
- Rule-guided modeling with normalization and conservation support
- Partially terminated system (PTS) packaging for reusable and privacy-aware modular release
- Calculation and impact assessment result presentation

## Reuse a saved project as a PTS

In the current source version, choose **Publish as PTS** in project management
and select an exact saved version. Unsaved edits are excluded. The existing PTS
compiler produces separate boundary inventories for each product, preserving
the source process and port even when products share the same Flow UUID.

Open another project's main graph and choose **Use published PTS** in the node
creation area. Select the source project and saved version, then add the
publication, connect its product ports, save, and calculate. The reference pins
the published artifact: publishing a newer source version does not silently
replace an existing reference. A repeated publication of the same saved version
reuses its artifact. Creating a PTS inside a project remains available.

Missing characterization factors are reported as incomplete results; unlinked
background inputs leave a partial inventory rather than a complete life-cycle
footprint. These source changes do not update previously released installers.

### Export a published PTS boundary (local operator)

From `nebula-lca-api`, an operator can export the approved boundary of one
exact published project version for out-of-band sharing:

```bash
python -m app.services.park_pts_export \
  --source-id example-source \
  --project-id <project-id> \
  --artifact-id <published-artifact-id>
```

The command reads the configured local database and writes one UTF-8 JSON
document to stdout. It does not write files or modify the database, and it
never selects a latest, active, or draft publication. The operator shares that
JSON document together with the `source-id`; it contains only source
provenance and the approved product columns (per-product inputs and elementary
flows). The document's `sha256` covers its schema version, source, and
products, so it verifies that a copy is internally consistent and unchanged.
It does not establish who created or authorized the document.

## Project Backup and Reproduction

Nebula's native project bundle (`*.nebula.zip`) is the lossless backup format for
restoring a project in another installation. It includes project metadata, every
saved graph version and layout, referenced redistributable Flow and unit records,
PTS definitions and artifacts, calculation requests, results, and a SHA-256
manifest. Use **Backup** and **Restore Backup** in project management, or call:

```text
GET  /api/native-project-bundles/projects/{project_id}
POST /api/native-project-bundles/import?conflict_policy=rename
```

TIDAS/ILCD export remains the standards-interchange path. Licensed background
database content, including ecoinvent inventories, is not redistributed in a
native bundle; exact external identities are recorded as dependencies and are
reported during restore when the destination installation must supply them.

## Windows Desktop

Download one of the Windows packages from the GitHub Releases page:

- **Installer**: run `Nebula LCA Setup 0.1.0.exe` and choose an installation directory.
- **Portable ZIP**: extract the entire archive, keep the `win-unpacked` directory intact, and run `Nebula LCA.exe` inside it. Do not run the application directly from the ZIP or copy only the executable.

Application data is stored separately under `%APPDATA%\nebula-lca-desktop`, so uninstalling or replacing the application files does not automatically remove the local database and settings.

> The current Windows packages are not code-signed. Windows Defender SmartScreen may display an "unknown publisher" warning. Verify the SHA-256 checksum published in the corresponding Release before running a downloaded package.

## Web / Docker Quick Start

1. Copy `env.example` to `.env`
2. Start the stack from the repository root

```bash
docker compose up -d --build
```

3. Open the web interface at `http://localhost:16988` by default

For deployment details, see `deploy/README.md`.
