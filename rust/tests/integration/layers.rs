use cachelib::layer::{LayerManifest, EROFS_MEDIA_TYPE};
use cachelib::store::FileStore;
use cachelib::NormalizedPath;
use std::io::{self, Read};
use std::sync::Barrier;

const DIGEST: &str = "sha256:bef57ec7f53a6d40beb640a780a639c83bc29ac8a9816f1fc6c5c6dcd93c4721";

#[test]
fn seal_manifest_round_trips_with_soldrix_hash() {
    let json = format!(
        r#"{{"schema":"soldrix.layer-manifest/v2","digest":"sha256:{}","kind":"sealed",
        "flavour":"é😀","inputs_digest":"sha256:{}","tools":{{"mkfs.erofs":"1.9"}},
        "dax":true,"size":2097152,"source":"sha256:{}"}}"#,
        "a".repeat(64),
        "b".repeat(64),
        "c".repeat(64)
    );
    let mut layer: LayerManifest = serde_json::from_str(&json).unwrap();
    assert_eq!(layer.media_type(), EROFS_MEDIA_TYPE);
    assert_eq!(
        layer.manifest_digest().unwrap(),
        "sha256:0f8c0d9655768a174766ef06d4dd1d595543a37ace949109953675ef86545c5f"
    );
    assert_eq!(
        serde_json::from_slice::<LayerManifest>(&layer.canonical_bytes().unwrap()).unwrap(),
        layer
    );

    let first = format!("sha256:{}", "f".repeat(64));
    let second = format!("sha256:{}", "0".repeat(64));
    layer.parent_chain = vec![first.clone(), second.clone()];
    let digest = layer.manifest_digest().unwrap();
    assert_eq!(
        serde_json::from_slice::<LayerManifest>(&layer.canonical_bytes().unwrap()).unwrap(),
        layer
    );
    assert_eq!(
        layer.lower_chain().collect::<Vec<_>>(),
        [&first, &second, &layer.digest]
    );
    layer.parent_chain.reverse();
    assert_ne!(layer.manifest_digest().unwrap(), digest);
}

#[test]
fn bad_digest_never_publishes() {
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path());
    let error = store.put_blob_stream(DIGEST, &b"bad"[..]).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        std::fs::read_dir(NormalizedPath::new(root.path()).join("blobs/sha256"))
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn concurrent_writers_publish_once() {
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path());
    let barrier = Barrier::new(2);
    let published = std::thread::scope(|scope| {
        let write = || {
            barrier.wait();
            store.put_blob_stream(DIGEST, &b"abcdef"[..]).unwrap()
        };
        let first = scope.spawn(write);
        let second = scope.spawn(write);
        [first.join().unwrap(), second.join().unwrap()]
    });
    assert_eq!(published.into_iter().filter(|won| *won).count(), 1);
    assert_eq!(
        std::fs::read_dir(NormalizedPath::new(root.path()).join("blobs/sha256"))
            .unwrap()
            .count(),
        1
    );
}

#[test]
fn range_reads_are_bounded() {
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path());
    store.put_blob_stream(DIGEST, &b"abcdef"[..]).unwrap();
    let mut bytes = Vec::new();
    store
        .open_blob_range(DIGEST, 2..5)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes, b"cde");
    assert_eq!(
        store.open_blob_range(DIGEST, 5..7).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}
