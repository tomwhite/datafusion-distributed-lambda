use async_trait::async_trait;
use datafusion::common::{Result, internal_datafusion_err};
use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::path::Path;
use object_store::{
    ClientConfigKey, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use url::Url;

/// The longest a write to S3 may take. A task writes its share of a shuffle
/// in one request, of up to S3's limit of 5 GB, which object_store's default
/// of 30 seconds is too short for. Other requests keep the default, so that
/// one that stalls is soon tried again.
const WRITE_TIMEOUT: &str = "120 seconds";

/// Makes an S3 store, with credentials and region from the environment, for
/// each bucket on first use: a worker can't know which buckets its tasks
/// read.
#[derive(Debug, Default)]
pub struct S3Registry(DefaultObjectStoreRegistry);

impl ObjectStoreRegistry for S3Registry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.0.register_store(url, store)
    }

    fn deregister_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        self.0.deregister_store(url)
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        let registered = self.0.get_store(url);
        if registered.is_ok() || url.scheme() != "s3" {
            return registered;
        }
        let bucket = url
            .host_str()
            .ok_or_else(|| internal_datafusion_err!("no bucket in {url}"))?;
        let s3 = AmazonS3Builder::from_env().with_bucket_name(bucket);
        let timeout = AmazonS3ConfigKey::Client(ClientConfigKey::Timeout);
        let writes = s3.clone().with_config(timeout, WRITE_TIMEOUT).build()?;
        let store: Arc<dyn ObjectStore> = Arc::new(Counted {
            store: Arc::new(s3.build()?),
            writes: Arc::new(writes),
        });
        self.0.register_store(url, Arc::clone(&store));
        Ok(store)
    }
}

/// The S3 requests this process has made, by what S3 bills them as. A Lambda
/// runs one invocation at a time, so a task's are the difference across it.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Requests {
    pub gets: usize,
    pub puts: usize,
    pub lists: usize,
}

static GETS: AtomicUsize = AtomicUsize::new(0);
static PUTS: AtomicUsize = AtomicUsize::new(0);
static LISTS: AtomicUsize = AtomicUsize::new(0);

impl Requests {
    pub(crate) fn so_far() -> Self {
        Self {
            gets: GETS.load(Ordering::Relaxed),
            puts: PUTS.load(Ordering::Relaxed),
            lists: LISTS.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn since(self, before: Self) -> Self {
        Self {
            gets: self.gets - before.gets,
            puts: self.puts - before.puts,
            lists: self.lists - before.lists,
        }
    }
}

const KEYS_PER_LIST_PAGE: usize = 1000;

/// Counts its store's requests. `get_ranges` must stay the trait's default,
/// which goes through `get_opts`: the inner store's wouldn't be counted.
/// HEADs go through `get_opts` too, and are billed as GETs. A multipart upload
/// isn't counted, as no task makes one.
#[derive(Debug)]
struct Counted {
    store: Arc<dyn ObjectStore>,
    /// The same store, with [`WRITE_TIMEOUT`].
    writes: Arc<dyn ObjectStore>,
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Counted({})", self.store)
    }
}

fn count_pages(
    listing: BoxStream<'static, object_store::Result<ObjectMeta>>,
) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
    LISTS.fetch_add(1, Ordering::Relaxed);
    listing
        .enumerate()
        .map(|(i, meta)| {
            if i > 0 && i % KEYS_PER_LIST_PAGE == 0 {
                LISTS.fetch_add(1, Ordering::Relaxed);
            }
            meta
        })
        .boxed()
}

#[async_trait]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        PUTS.fetch_add(1, Ordering::Relaxed);
        self.writes.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        GETS.fetch_add(1, Ordering::Relaxed);
        self.store.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.store.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        count_pages(self.store.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        count_pages(self.store.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        LISTS.fetch_add(1, Ordering::Relaxed);
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.store.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn counts_requests_as_s3_bills_them() -> object_store::Result<()> {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let store = Counted {
            store: Arc::clone(&inner),
            writes: inner,
        };
        let path = Path::from("a");
        store.put(&path, vec![0u8; 4 << 20].into()).await?;
        let before = Requests::so_far();
        store
            .get_ranges(&path, &[0..10, 3 << 20..(3 << 20) + 10])
            .await?;
        store.head(&path).await?;
        for i in 0..KEYS_PER_LIST_PAGE {
            store
                .put(&Path::from(format!("b/{i}")), vec![].into())
                .await?;
        }
        store.list(Some(&Path::from("b"))).count().await;
        let made = Requests::so_far().since(before);
        assert_eq!(
            (made.gets, made.puts, made.lists),
            (3, KEYS_PER_LIST_PAGE, 1)
        );
        Ok(())
    }
}
