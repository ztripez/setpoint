//! Real component execution and rejection of hostile or incompatible inputs.
mod support;
use setpoint_wasm::{Error, Host};

#[tokio::test]
async fn digest_identity_and_component_contract() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = support::component(directory.path(), "ok", "", b"hello", false)?;
    let host = Host::new().await?;
    let digest = Host::digest(&path).await?;
    assert_eq!(host.run(&path, &digest, vec![]).await?, b"hello");
    assert!(matches!(
        host.run(&path, "wrong", vec![]).await,
        Err(Error::Digest { .. })
    ));
    assert!(matches!(
        host.run(&path, &digest, vec![0; 65537]).await,
        Err(Error::Limit("input"))
    ));
    std::fs::write(&path, b"replaced")?;
    assert!(matches!(
        host.run(&path, &digest, vec![]).await,
        Err(Error::Digest { .. })
    ));
    let bad_digest = Host::digest(&path).await?;
    assert!(matches!(
        host.run(&path, &bad_digest, vec![]).await,
        Err(Error::Wasm(_))
    ));
    // Core modules and components missing the required export are not extensions.
    for (name, text) in [
        ("core", "(module)"),
        ("empty", "(component)"),
        ("import", "(component (import \"forbidden\" (func)))"),
    ] {
        let path = directory.path().join(name);
        std::fs::write(&path, wat::parse_str(text)?)?;
        assert!(matches!(
            host.run(&path, &Host::digest(&path).await?, vec![]).await,
            Err(Error::Wasm(_))
        ));
    }
    Ok(())
}

#[tokio::test]
async fn traps_fuel_memory_and_guest_errors_are_bounded() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let host = Host::new().await?;
    for (name, body, expected) in [
        ("trap", "unreachable", "unreachable"),
        ("loop", "(loop $forever br $forever)", "fuel"),
        ("memory", "i32.const 257 memory.grow drop", "memory"),
    ] {
        let path = support::component(directory.path(), name, body, b"", false)?;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            host.run(&path, &Host::digest(&path).await?, vec![]),
        )
        .await?;
        let Err(Error::Wasm(error)) = result else {
            anyhow::bail!("expected {name} trap")
        };
        assert!(format!("{error:#}").contains(expected), "{error:#}");
    }
    let path = support::component(directory.path(), "rejected", "", b"missing title", true)?;
    assert!(
        matches!(host.run(&path, &Host::digest(&path).await?, vec![]).await, Err(Error::Guest(message)) if message == "missing title")
    );
    // A prior trap cannot poison the next fresh instance.
    let path = support::component(directory.path(), "healthy", "", b"healthy", false)?;
    assert_eq!(
        host.run(&path, &Host::digest(&path).await?, vec![]).await?,
        b"healthy"
    );
    Ok(())
}

#[tokio::test]
async fn oversized_files_and_outputs_are_rejected() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("large.wasm");
    std::fs::File::create(&path)?.set_len(8 * 1024 * 1024 + 1)?;
    assert!(matches!(
        Host::digest(&path).await,
        Err(Error::Limit("file"))
    ));
    let path = directory.path().join("output.wasm");
    // A valid two-page memory contains an output exceeding the host contract.
    let wat = r#"(component
        (core module $m
            (memory (export "memory") 2)
            (func (export "realloc") (param i32 i32 i32 i32) (result i32) i32.const 0)
            (func (export "run") (param i32 i32) (result i32)
                i32.const 4 i32.const 32 i32.store
                i32.const 8 i32.const 65537 i32.store i32.const 0))
        (core instance $i (instantiate $m))
        (func (export "run") (param "input" (list u8)) (result (result (list u8) (error string)))
            (canon lift (core func $i "run") (memory (core memory $i "memory")) (realloc (core func $i "realloc")))))"#;
    std::fs::write(&path, wat::parse_str(wat)?)?;
    let host = Host::new().await?;
    assert!(matches!(
        host.run(&path, &Host::digest(&path).await?, vec![]).await,
        Err(Error::Limit("output"))
    ));
    Ok(())
}

#[tokio::test]
async fn validation_checks_abi_without_running_the_export() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let host = Host::new().await?;
    let path = support::component(
        directory.path(),
        "loop",
        "(loop $forever br $forever)",
        b"",
        false,
    )?;
    host.validate(&path, &Host::digest(&path).await?).await?;
    // A differently typed run export is present but cannot satisfy transform.wit.
    let wrong = r#"(component
        (core module $m (func (export "run")))
        (core instance $i (instantiate $m))
        (func (export "run") (canon lift (core func $i "run"))))"#;
    std::fs::write(&path, wat::parse_str(wrong)?)?;
    assert!(
        host.validate(&path, &Host::digest(&path).await?)
            .await
            .is_err()
    );
    Ok(())
}
