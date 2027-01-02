# Approved v0.3.0 batch delivery contract

The four GitHub release assets of `v0.3.0` are the approved delivery source. No `.nupkg` is tracked in Git at that tag. `deliveries/v0.3.0.json` pins the tag commit, four asset names, PackageIds, versions and SHA-256 digests. Delivery never rebuilds these packages or moves the tag.

Publication to any private registry is operated outside this public repository. There is no public private-registry dispatch. Registry endpoints, local trust configuration and deployment details must not be stored here. The optional helper requires an explicit HTTPS registry URL, CA file and compose directory; those settings are supplied only in an authorized environment. The GitHub Packages release workflow remains unchanged.

All four nuspec identities and digests, the release tag and every already-published version are checked before any write. Any conflict aborts the whole batch. Identical versions are accepted; missing versions are printed and uploaded. Every upload and the complete final batch are downloaded and compared byte for byte.

If interrupted, an authorized operator can repeat the approved reference. Already accepted identical packages are skipped; the initial missing list shows remaining work. Never change a manifest to bypass a registry conflict. A batch is not an atomic registry transaction: an interruption can leave a verified prefix, recovered by the next run. Package versions are immutable. Keys never enter URLs, workflow inputs, arguments, or receipts.

Offline contract tests: `python3 -m unittest discover -s tests/publication -v`. They cover a conflict in the final package before any write, identical packages, missing packages, an interrupted accepted upload, and post-upload mismatch. The public validation workflow runs these tests without accessing a private registry.
