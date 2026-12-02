use tokio::io::AsyncReadExt;
use vyuh::{Error, FileStorage, FileStorageError, Site, SiteConf, WriteMode, bundles};

async fn local_site(dir: &tempfile::TempDir) -> Result<Site, Error> {
    Site::build(
        SiteConf::default()
            .log_init(false)
            .project_dir(dir.path().to_string_lossy()),
        bundles::bundle([]),
    )
    .await
    .map_err(Error::other)
}

async fn bytes(store: &FileStorage, key: &str) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    store.open(key).await?.read_to_end(&mut out).await?;
    Ok(out)
}

/// A race publishes exactly one complete value; both overwrite APIs can subsequently replace it.
#[tokio::test]
async fn atomic_create() -> Result<(), Error> {
    let dir = tempfile::tempdir()?;
    let site = local_site(&dir).await?;
    let store = site.file_storage();
    let key = "work/result.bin";
    let a = vec![1; 262_144];
    let b = vec![2; 131_072];
    let (first, second) = tokio::join!(
        store.write_with_mode(key, a.as_slice(), WriteMode::Create),
        store.write_with_mode(key, b.as_slice(), WriteMode::Create),
    );
    assert!(matches!(
        (&first, &second),
        (Ok(()), Err(FileStorageError::AlreadyExists))
            | (Err(FileStorageError::AlreadyExists), Ok(()))
    ));
    assert_eq!(bytes(store, key).await?, if first.is_ok() { a } else { b });
    store
        .write_with_mode(key, b"x".as_slice(), WriteMode::Overwrite)
        .await?;
    assert_eq!(bytes(store, key).await?, b"x");
    store.write(key, b"".as_slice()).await?;
    assert!(bytes(store, key).await?.is_empty());
    Ok(())
}

/// Even a partial input followed by an I/O error neither publishes an absent key nor disturbs an existing one.
#[tokio::test]
async fn interrupted_writes() -> Result<(), Error> {
    use axum::body::Bytes;
    use tokio_util::io::StreamReader;
    let dir = tempfile::tempdir()?;
    let site = local_site(&dir).await?;
    let store = site.file_storage();
    store.write("winner", b"original".as_slice()).await?;
    for mode in [WriteMode::Create, WriteMode::Overwrite] {
        for key in ["winner", "absent"] {
            let input = StreamReader::new(futures::stream::iter([
                Ok(Bytes::from_static(b"partial")),
                Err(std::io::Error::other("input failed")),
            ]));
            assert!(matches!(
                store.write_with_mode(key, input, mode).await,
                Err(FileStorageError::Io(_))
            ));
        }
    }
    assert_eq!(bytes(store, "winner").await?, b"original");
    assert!(matches!(store.open("absent").await,
        Err(FileStorageError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound));
    Ok(())
}

/// The staged bytes of a live writer remain invisible until its reader reaches EOF.
#[tokio::test]
async fn publication_visibility() -> Result<(), Error> {
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir()?;
    let site = local_site(&dir).await?;
    let store = site.file_storage();
    for mode in [WriteMode::Create, WriteMode::Overwrite] {
        let (mut sender, reader) = tokio::io::duplex(1);
        let observe = async {
            // More than the pipe capacity: the writer has consumed bytes, but has not seen EOF.
            sender.write_all(b"new bytes").await?;
            if mode == WriteMode::Create {
                assert!(matches!(store.open("live").await,
                    Err(FileStorageError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound));
            } else {
                assert_eq!(bytes(store, "live").await?, b"old");
            }
            sender.shutdown().await?;
            Ok::<(), Error>(())
        };
        let (write, observed) = tokio::join!(store.write_with_mode("live", reader, mode), observe);
        observed?;
        write?;
        assert_eq!(bytes(store, "live").await?, b"new bytes");
        store.write("live", b"old".as_slice()).await?;
    }
    Ok(())
}

/// Each emulator test owns a fresh key namespace.
#[cfg(feature = "storage-s3")]
async fn emulator_site(dir: &tempfile::TempDir) -> Result<Site, Error> {
    use vyuh::{S3Conf, StorageName, UploadConf};
    let endpoint = std::env::var("VYUH_TEST_S3_ENDPOINT").map_err(Error::other)?;
    let conf = SiteConf::default()
        .log_init(false)
        .project_dir(dir.path().to_string_lossy())
        .uploads(UploadConf {
            s3: Some(S3Conf {
                credential_env_prefix: None,
                bucket: "vyuh-contract".into(),
                region: "us-east-1".into(),
                endpoint: Some(endpoint),
                prefix: Some(StorageName::new(uuid::Uuid::now_v7().to_string())?),
            }),
            ..Default::default()
        });
    Site::build(conf, bundles::bundle([]))
        .await
        .map_err(Error::other)
}

/// Verifies both conditional operations over HTTP against a previously committed key.
#[cfg(feature = "storage-s3")]
#[tokio::test]
#[ignore = "requires VYUH_TEST_S3_ENDPOINT and a disposable vyuh-contract bucket"]
async fn emulator_existing_key() -> Result<(), Error> {
    let dir = tempfile::tempdir()?;
    let site = emulator_site(&dir).await?;
    let store = site.file_storage();
    for n in [127, 8 * 1024 * 1024 + 71] {
        let winner = vec![3; n];
        let later = vec![4; n];
        store
            .write_with_mode("artifact", winner.as_slice(), WriteMode::Create)
            .await?;
        assert!(matches!(
            store
                .write_with_mode("artifact", later.as_slice(), WriteMode::Create)
                .await,
            Err(FileStorageError::AlreadyExists)
        ));
        assert_eq!(bytes(store, "artifact").await?, winner);
        store.delete("artifact").await?;
    }
    Ok(())
}

/// Requires atomic enforcement at the endpoint, including between simultaneous multipart completions.
#[cfg(feature = "storage-s3")]
#[tokio::test]
#[ignore = "requires VYUH_TEST_S3_ENDPOINT and a disposable vyuh-contract bucket"]
async fn emulator_create_races() -> Result<(), Error> {
    let dir = tempfile::tempdir()?;
    let site = emulator_site(&dir).await?;
    let store = site.file_storage();
    for n in [127, 8 * 1024 * 1024 + 71] {
        let a = vec![1; n];
        let b = vec![2; n];
        let (first, second) = tokio::join!(
            store.write_with_mode("race", a.as_slice(), WriteMode::Create),
            store.write_with_mode("race", b.as_slice(), WriteMode::Create),
        );
        assert!(
            matches!(
                (&first, &second),
                (Ok(()), Err(FileStorageError::AlreadyExists))
                    | (Err(FileStorageError::AlreadyExists), Ok(()))
            ),
            "race at {n} bytes: {first:?}, {second:?}"
        );
        assert_eq!(
            bytes(store, "race").await?,
            if first.is_ok() { a } else { b }
        );
        store.write("race", b"overwritten".as_slice()).await?;
        assert_eq!(bytes(store, "race").await?, b"overwritten");
        store.delete("race").await?;
    }
    Ok(())
}
