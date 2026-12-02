use super::scan;

/// A small disk page rescans the flat directory without retaining all its names.
#[test]
fn scan_cost() -> std::io::Result<()> {
    let root = tempfile::tempdir()?;
    for n in 0..1024 {
        std::fs::write(root.path().join(format!("key-{n:04}")), [])?;
    }
    for after in [None, Some("key-0009")] {
        let (mut examined, mut peak) = (0, 0);
        let keys = scan(root.path(), "key-", 10, after, |size| {
            examined += 1;
            peak = peak.max(size);
        })?;
        assert_eq!((examined, peak, keys.len()), (1024, 11, 11));
    }
    Ok(())
}
