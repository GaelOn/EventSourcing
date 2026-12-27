# Publish the approved v0.3.0 batch

The owner explicitly approved the four GitHub release assets of `v0.3.0` as the delivery source. No `.nupkg` is tracked in Git at that tag. `deliveries/v0.3.0.json` pins the tag commit, four asset names, PackageIds, versions and SHA-256 digests. Publication never rebuilds these packages or moves the tag. The existing GitHub Packages release workflow remains unchanged.

Run **Publish EventSourcing batch to BaGetter** on main with `delivery_ref=v0.3.0` (or its exact pinned commit). A dedicated Mac CI runner uses the existing BaGetter Docker secret; no new credential is stored in this repository. All four nuspec identities and digests, the release tag and every already-published version are checked before any write. Any conflict aborts the whole batch. Identical versions are accepted; missing versions are printed and uploaded. Every upload and the complete final batch are downloaded and compared byte for byte.

After an interruption, dispatch the same reference again. Already accepted identical packages are skipped; the initial missing list shows remaining work. Never change a manifest to bypass a registry conflict. The workflow uploads its non-secret receipt even when publication fails. A batch is not an atomic registry transaction: an interruption can leave a verified prefix, recovered by the next run.

Local contract tests: `python3 -m unittest discover -s tests/publication -v`. They cover a conflict in the final package before any write, identical packages, missing packages, an interrupted accepted upload, and post-upload mismatch. Source regression: `dotnet restore EventSourcing.slnx`, `dotnet build EventSourcing.slnx --no-restore`, `dotnet test EventSourcing.slnx --no-build` (243 passing).

Registry and CA: `https://nuget.phronesia.home.arpa:18443`, `/Users/ci/services/phronesia-nuget/phronesia-nuget-ca.crt`. Package versions are immutable. Keys never enter URLs, workflow inputs, arguments, or receipts.
