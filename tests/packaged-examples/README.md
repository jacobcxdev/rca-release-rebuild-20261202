# Examples that use packaged crates

The [examples](../../examples/README.md) contain the source code.
These manifests select the same dependencies and features, but get RCA from a temporary registry instead of the workspace.
Features used only by tests or secondary examples stay in dev-dependencies.

The [package check](../../scripts/verify-packaged-downstream.sh) copies the application source, integration tests, and any recipe programs alongside each manifest.
After Cargo downloads the dependencies, the script runs the tests and applications offline.
It also runs the four [recipe programs](../../examples/README.md#worked-recipes).
The workspace tests check the behaviour in those recipes.
