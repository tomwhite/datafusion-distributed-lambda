use datafusion::common::{Result, internal_datafusion_err};
use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use std::sync::Arc;
use url::Url;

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
        let store: Arc<dyn ObjectStore> = Arc::new(
            AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .build()?,
        );
        self.0.register_store(url, Arc::clone(&store));
        Ok(store)
    }
}
