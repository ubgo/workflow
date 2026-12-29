# legacy: v0.2, kept aside

This folder holds the whole v0.2 library, its guides (`docs/`) and its examples while v0.3 is built at the repository root. It is not part of the v0.3 build, is never tagged and never released: v0.2 lives at its own tags and on `main`.

- `legacy/go.work` builds it on its own: `cd legacy && go build ./...`, or `task legacy:build` from the root.
- `clock` and `cron` are links to the root packages, which v0.3 keeps unchanged at the same paths.
- A package leaves this folder when its v0.3 replacement exists and the drop of what it does not carry over is approved. Nothing is deleted before that.
