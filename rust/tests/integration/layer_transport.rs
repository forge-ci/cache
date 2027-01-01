use cachelib::cache_retention::{
    plan_cache_retention, CacheObject, CacheRetentionPolicy, CacheScope, ScopePolicy,
};
use cachelib::store::{digest_of, FileStore};
use cachelib::transport::{compress_layer, LayerPull, TransportBlob};
use cachelib::NormalizedPath;
use sha2::{Digest, Sha256};
use std::io::{self, BufRead, BufReader, Cursor, Write};
use std::net::TcpListener;

#[test]
fn compressed_transport_verifies_image_digest() {
    let image = vec![42; 2 << 20];
    let digest = format!("sha256:{:x}", Sha256::digest(&image));
    let remote = tempfile::tempdir().unwrap();
    let store = FileStore::open(remote.path());
    let blob = compress_layer(&store, &digest, image.len() as u64, &image[..]).unwrap();
    assert!(blob.size < image.len() as u64);
    assert_ne!(blob.digest, digest);
    let cache = tempfile::tempdir().unwrap();
    let pull = LayerPull::new(cache.path());
    let path = pull
        .ensure(&digest, image.len() as u64, &blob, |offset| {
            store.open_blob_range(&blob.digest, offset..blob.size)
        })
        .unwrap();
    assert_eq!(digest_of(&path).unwrap(), digest);
    assert!(compress_layer(
        &store,
        &digest,
        image.len() as u64,
        &vec![0; image.len()][..]
    )
    .is_err());
}

#[test]
fn pull_retries_an_interrupted_read() {
    use std::io::Read;

    struct InterruptedOnce<R>(R, bool);

    impl<R: Read> Read for InterruptedOnce<R> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if !std::mem::replace(&mut self.1, true) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            self.0.read(buffer)
        }
    }

    let image = vec![5; 2 << 20];
    let digest = format!("sha256:{:x}", Sha256::digest(&image));
    let encoded = zstd::encode_all(&image[..], 1).unwrap();
    let blob = TransportBlob {
        digest: format!("sha256:{:x}", Sha256::digest(&encoded)),
        size: encoded.len() as u64,
    };
    let cache = tempfile::tempdir().unwrap();
    let path = LayerPull::new(cache.path())
        .ensure(&digest, image.len() as u64, &blob, |_| {
            Ok(InterruptedOnce(Cursor::new(&encoded), false))
        })
        .unwrap();
    assert_eq!(digest_of(&path).unwrap(), digest);
}

#[test]
fn pull_resumes_and_rejects_wrong_image() {
    let image = vec![5; 2 << 20];
    let digest = format!("sha256:{:x}", Sha256::digest(&image));
    let encoded = zstd::encode_all(&image[..], 1).unwrap();
    let blob = TransportBlob {
        digest: format!("sha256:{:x}", Sha256::digest(&encoded)),
        size: encoded.len() as u64,
    };
    let cache = tempfile::tempdir().unwrap();
    let pull = LayerPull::new(cache.path());
    let split = encoded.len() / 2;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mut layer = manifest(digest.clone(), image.len() as u64);
    layer.transport = Some(blob.clone());
    std::thread::scope(|scope| {
        let server = scope.spawn(|| {
            for offset in [0, split] {
                let (mut socket, _) = listener.accept().unwrap();
                let mut request = BufReader::new(&socket);
                let mut range = None;
                loop {
                    let mut line = String::new();
                    if request.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':') {
                        if name.eq_ignore_ascii_case("Range") {
                            range = Some(value.trim().to_string());
                        }
                    }
                }
                let size = encoded.len();
                if offset == 0 {
                    assert!(range.is_none());
                    write!(socket, "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n").unwrap();
                    socket.write_all(&encoded[..split]).unwrap();
                } else {
                    assert_eq!(range, Some(format!("bytes={split}-")));
                    write!(
                        socket,
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {split}-{}/{size}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        size - 1,
                        size - split,
                    ).unwrap();
                    socket.write_all(&encoded[split..]).unwrap();
                }
            }
        });
        let first = pull.ensure_http(&base, None, &layer);
        let second = pull.ensure_http(&base, None, &layer);
        server.join().unwrap();
        assert!(first.is_err());
        assert_eq!(digest_of(&second.unwrap()).unwrap(), digest);
    });

    let wrong = format!("sha256:{}", "0".repeat(64));
    let error = pull
        .ensure(&wrong, image.len() as u64, &blob, |_| {
            Ok(Cursor::new(&encoded))
        })
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(!NormalizedPath::new(cache.path()).join(&wrong[7..]).exists());

    // A valid decoded image must still be rejected if its transport digest differs.
    let fresh = tempfile::tempdir().unwrap();
    let bad_transport = TransportBlob {
        digest: wrong,
        size: blob.size,
    };
    let pull = LayerPull::new(fresh.path());
    let error = pull
        .ensure(&digest, image.len() as u64, &bad_transport, |_| {
            Ok(Cursor::new(&encoded))
        })
        .unwrap_err();
    assert_eq!(error.to_string(), "compressed layer digest mismatch");
    assert!(!NormalizedPath::new(fresh.path())
        .join(&digest[7..])
        .exists());
    let error = pull
        .ensure(&digest, image.len() as u64, &bad_transport, |offset| {
            assert_eq!(offset, 0);
            Ok(Cursor::new(&encoded))
        })
        .unwrap_err();
    assert_eq!(error.to_string(), "compressed layer digest mismatch");
}

#[test]
fn retention_is_deterministic_per_scope_and_protects_live_data() {
    let object = |id: &str, repo: &str, pinned, in_use| CacheObject {
        id: id.into(),
        cache_scope: Some(CacheScope {
            tenant: "t".into(),
            repo: repo.into(),
            git_ref: "main".into(),
        }),
        size_bytes: 10,
        pinned,
        in_use,
        ..Default::default()
    };
    let mut objects = vec![
        object("a", "first", false, false),
        object("b", "first", false, false),
        object("a", "second", true, false),
        object("b", "second", false, true),
    ];
    let policy = CacheRetentionPolicy {
        defaults: ScopePolicy {
            byte_budget: Some(10),
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = plan_cache_retention(&objects, &policy, 0);
    objects.reverse();
    assert_eq!(plan, plan_cache_retention(&objects, &policy, 0));
    let evicted: Vec<_> = plan.verdicts.iter().filter(|v| v.evict.is_some()).collect();
    assert_eq!(evicted.len(), 1);
    assert_eq!(evicted[0].id, "a");
    assert_eq!(evicted[0].cache_scope.as_ref().unwrap().repo, "first");
    assert_eq!(plan.warnings.len(), 1);
}

fn manifest(digest: String, size: u64) -> cachelib::layer::LayerManifest {
    cachelib::layer::LayerManifest {
        dax: true,
        source: digest.clone(),
        inputs_digest: digest.clone(),
        digest,
        flavour: "test".into(),
        kind: "base".into(),
        media_type: None,
        parent_chain: Vec::new(),
        schema: cachelib::layer::LAYER_SCHEMA.into(),
        scope: None,
        size,
        tools: Default::default(),
        transport: None,
    }
}

#[test]
fn sweep_keeps_blobs_referenced_by_pinned_or_leased_sets() {
    use cachelib::layer_store::LayerStore;
    let root = tempfile::tempdir().unwrap();
    let store = LayerStore::open(root.path());
    let image = vec![12; 2 << 20];
    let digest = format!("sha256:{:x}", Sha256::digest(&image));
    let layer = manifest(digest, image.len() as u64);
    let scope = |repo: &str| CacheScope {
        tenant: "tenant".into(),
        repo: repo.into(),
        git_ref: "main".into(),
    };
    let publish = |repo: &str, pinned| {
        store
            .publish(
                CacheObject {
                    cache_scope: Some(scope(repo)),
                    pinned,
                    ..Default::default()
                },
                vec![layer.clone()],
                |_| Ok(&image[..]),
            )
            .unwrap()
    };
    let evict = publish("evict", false);
    let pinned = publish("pin", true);
    let used = publish("used", false);
    let lease = store
        .lease(Some(&scope("used")), &used.retention.id)
        .unwrap()
        .unwrap();
    let transport = evict.layers[0].transport.as_ref().unwrap();
    let blob_store = FileStore::open(NormalizedPath::new(root.path()).join("layers"));
    assert!(store
        .get(Some(&scope("pin")), &evict.retention.id)
        .unwrap()
        .is_none());

    let policy = CacheRetentionPolicy {
        defaults: ScopePolicy {
            byte_budget: Some(0),
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = store.sweep(&policy, 1).unwrap();
    assert_eq!(plan.warnings.len(), 2);
    assert!(store
        .get(Some(&scope("evict")), &evict.retention.id)
        .unwrap()
        .is_none());
    assert!(blob_store.has_blob(&transport.digest));
    store
        .set_liveness(Some(&scope("pin")), &pinned.retention.id, false, false, 1)
        .unwrap();
    store.sweep(&policy, 1).unwrap();
    assert!(blob_store.has_blob(&transport.digest));
    drop(lease);
    store.sweep(&policy, 1).unwrap();
    assert!(!blob_store.has_blob(&transport.digest));
}

#[test]
#[ignore = "requires an EROFS image, NVMe scratch, and a running cache_server"]
fn benchmark_verified_six_gib_http_pull() {
    use cachelib::layer_store::LayerStore;
    use std::fs::{self, File};
    use std::time::Instant;

    let image = NormalizedPath::new(std::env::var_os("CACHE_BENCH_IMAGE").unwrap());
    let root = NormalizedPath::new(std::env::var_os("CACHE_BENCH_STORE").unwrap());
    let base = std::env::var("CACHE_BENCH_URL").unwrap();
    let size = fs::metadata(&image).unwrap().len();
    assert!(size >= 6 << 30 && size.is_multiple_of(2 << 20));
    let digest = digest_of(&image).unwrap();
    let manifest = manifest(digest.clone(), size);
    let set = LayerStore::open(&root)
        .publish(CacheObject::default(), vec![manifest], |_| {
            File::open(&image)
        })
        .unwrap();

    let node = tempfile::tempdir_in(root).unwrap();
    let start = Instant::now();
    let layer = &set.layers[0];
    let path = LayerPull::new(node.path())
        .ensure_http(&base, None, layer)
        .unwrap();
    let elapsed = start.elapsed();
    assert_eq!(fs::metadata(&path).unwrap().len(), size);
    assert_eq!(digest_of(&path).unwrap(), digest);
    let rate = size as f64 / (1 << 20) as f64 / elapsed.as_secs_f64();
    eprintln!(
        "Verified EROFS HTTP pull: {rate:.1} MiB/s in {elapsed:.2?} ({} encoded bytes)",
        layer.transport.as_ref().unwrap().size
    );
    assert!(rate >= 400.0, "{rate:.1} MiB/s is below 400 MiB/s");
}
