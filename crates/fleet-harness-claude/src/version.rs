pub(crate) fn supported(version: &str) -> bool {
    semver::Version::parse(version).is_ok_and(|version| version >= semver::Version::new(2, 1, 248))
}
