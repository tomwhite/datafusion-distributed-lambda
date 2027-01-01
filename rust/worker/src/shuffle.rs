//! A shuffle's rows, on their way between two stages. Each task of the first
//! stage, a producer, splits its rows by hash into partitions, and each task
//! of the second, a consumer, reads its own partitions from every producer.
//!
//! A producer writes one blob: its partitions, each an Arrow IPC stream, one
//! after another. A consumer's partitions are consecutive, so it reads them
//! from a producer's blob as one range of bytes. A small blob is returned in
//! the task's output and passed on by the client. A larger one goes to an
//! object store, such as S3, and only its name and its partitions' lengths go
//! through the client.
//!
//! A shuffle between many tasks has a great many partitions, and a consumer
//! is told of every producer, so what each adds is kept small. An IPC stream
//! starts with its schema, which can be larger than a partition's rows. It's
//! left out, as a consumer has it from its plan. The URL that the objects'
//! names follow is sent to a consumer once, not with each name.
//!
//! In a consumer, DFD's `NetworkShuffleExec` reads its producers through a
//! [`WorkerChannel`], DFD's interface to its workers. [`ShuffleChannel`]
//! implements it over the blobs, so DFD decides which partitions are read,
//! and merges them in order if they're sorted.
//!
//! A broadcast, which sends all of a small table to every task of a join, is
//! passed on in the same way. Each producer writes its share of the table
//! once, and every consumer reads all of every blob.

use crate::external;
use arrow::ipc::CompressionType;
use arrow::ipc::MetadataVersion;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_select::dictionary::garbage_collect_any_dictionary;
use async_trait::async_trait;
use base64::prelude::*;
use bytes::Bytes;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, make_array,
};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::runtime::{JoinSet, SpawnedTask};
use datafusion::common::{
    DataFusionError, Result, internal_datafusion_err, internal_err, plan_err,
};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_distributed::{
    ChannelResolver, CoordinatorToWorkerMsg, ExecuteTaskRequest, GetWorkerInfoRequest,
    GetWorkerInfoResponse, SetPlanRequest, WorkerChannel, WorkerToCoordinatorMsg,
};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use http::HeaderMap;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{Cursor, Read};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Semaphore;
use url::Url;
use uuid::Uuid;

/// The blobs a task reads at once. A Lambda's S3 throughput stops growing at
/// about 16 parallel reads (Starling, section 3.3: arxiv.org/abs/1911.11727).
const MAX_READS: usize = 16;

/// How a producer's rows are to reach its consumers.
#[derive(Clone, Deserialize, Serialize)]
pub struct ShuffleWrite {
    /// The URL that blobs are written under, the same for all of a shuffle's
    /// producers, or `None` to return every blob in its task's output.
    pub location: Option<String>,
    /// The largest blob returned in its task's output, rather than written
    /// to `location`.
    pub inline_bytes: usize,
    /// `lz4`, `zstd` or `none`, as DFD's `distributed.compression`.
    pub compression: String,
}

/// A producer's blob.
#[derive(Clone, Deserialize, Serialize)]
pub struct Shuffled {
    /// Each partition's bytes, in order. An empty partition has none.
    lengths: Vec<usize>,
    data: Data,
}

/// Named in a letter, as [`ShuffleSlice`]'s fields are.
#[derive(Clone, Deserialize, Serialize)]
enum Data {
    /// The bytes themselves, in base64.
    #[serde(rename = "i")]
    Inline(String),
    /// The name of the object holding them, under the shuffle's location.
    #[serde(rename = "o")]
    Object(String),
}

/// One consumer's share of a producer's blob. Its fields are named in a
/// letter, as the client sends one for every producer and consumer.
#[derive(Clone, Deserialize, Serialize)]
pub struct ShuffleSlice {
    /// Each of its partitions' bytes.
    #[serde(rename = "l")]
    lengths: Vec<usize>,
    /// Where they start in `data`.
    #[serde(rename = "s")]
    start: usize,
    #[serde(flatten)]
    data: Data,
}

/// One consumer's share of a shuffle.
#[derive(Clone, Deserialize, Serialize)]
pub struct ShuffleRead {
    /// The producers' [`ShuffleWrite::location`].
    pub location: Option<String>,
    /// The first of the consumer's partitions, as the producers number them.
    pub first: usize,
    /// Its share of each producer's blob.
    pub producers: Vec<ShuffleSlice>,
}

/// What reading a [`ShuffleSlice`] takes, besides the slice.
pub struct ShuffleSource<'a> {
    /// The producers' [`ShuffleWrite::location`].
    pub location: Option<&'a str>,
    /// Of the producers' plan.
    pub schema: &'a SchemaRef,
    pub runtime: &'a Arc<RuntimeEnv>,
    pub reads: &'a Arc<Reads>,
}

/// The reads of a task, or of the client.
pub struct Reads {
    /// One of which each read of an object holds.
    permits: Semaphore,
    /// Read so far, from objects or inline.
    bytes: AtomicUsize,
}

impl Default for Reads {
    fn default() -> Self {
        Self {
            permits: Semaphore::new(MAX_READS),
            bytes: AtomicUsize::new(0),
        }
    }
}

impl Reads {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
}

impl Shuffled {
    /// The blob's bytes.
    pub(crate) fn bytes(&self) -> usize {
        self.lengths.iter().sum()
    }

    /// The URL of the object holding the blob, written to `location`, if it
    /// isn't inline.
    pub fn object(&self, location: &str) -> Option<String> {
        match &self.data {
            Data::Inline(_) => None,
            Data::Object(name) => Some(object_url(location, name)),
        }
    }

    /// The share of a consumer that reads `partitions`, holding no other
    /// consumer's rows.
    pub fn slice(&self, partitions: Range<usize>) -> Result<ShuffleSlice> {
        let Some(lengths) = self.lengths.get(partitions.clone()) else {
            return internal_err!("partitions {partitions:?} of {}", self.lengths.len());
        };
        let start: usize = self.lengths[..partitions.start].iter().sum();
        let len: usize = lengths.iter().sum();
        let (start, data) = match &self.data {
            Data::Object(name) => (start, Data::Object(name.clone())),
            Data::Inline(blob) => {
                let blob = BASE64_STANDARD.decode(blob).map_err(external)?;
                let share = blob.get(start..start + len).ok_or_else(|| {
                    internal_datafusion_err!("a blob shorter than its partitions")
                })?;
                (0, Data::Inline(BASE64_STANDARD.encode(share)))
            }
        };
        Ok(ShuffleSlice {
            lengths: lengths.to_vec(),
            start,
            data,
        })
    }
}

impl ShuffleSlice {
    /// Each partition's rows. The bytes are read once, when a partition is
    /// first polled.
    ///
    /// The read runs in a task of its own, cancelled if every partition is
    /// dropped. So once begun it finishes, and gives back its permit, even if
    /// nothing polls the partition that began it, as when a client stops
    /// partway through a query's result.
    pub fn streams(self, source: &ShuffleSource) -> Vec<BoxStream<'static, Result<RecordBatch>>> {
        let mut end = 0;
        let ranges: Vec<_> = self
            .lengths
            .iter()
            .map(|len| {
                end += len;
                end - len..end
            })
            .collect();
        let location = source.location.map(String::from);
        let (runtime, reads) = (Arc::clone(source.runtime), Arc::clone(source.reads));
        let bytes = async move {
            let read = async move { self.read(location.as_deref(), &runtime, &reads).await };
            let read = SpawnedTask::spawn(read).join().await;
            read.map_err(external).flatten().map_err(Arc::new)
        }
        .boxed()
        .shared();
        ranges
            .into_iter()
            .map(|range| {
                if range.is_empty() {
                    return stream::empty().boxed();
                }
                let (bytes, schema) = (bytes.clone(), Arc::clone(source.schema));
                stream::once(async move {
                    let bytes = bytes.await.map_err(DataFusionError::Shared)?;
                    let batches = decode(&schema, bytes.slice(range))?;
                    Ok::<_, DataFusionError>(stream::iter(batches.map(|batch| Ok(batch?))))
                })
                .try_flatten()
                .boxed()
            })
            .collect()
    }

    async fn read(
        &self,
        location: Option<&str>,
        runtime: &RuntimeEnv,
        reads: &Reads,
    ) -> Result<Bytes> {
        let len: usize = self.lengths.iter().sum();
        let bytes = match (&self.data, location) {
            (Data::Inline(share), _) => BASE64_STANDARD.decode(share).map_err(external)?.into(),
            (Data::Object(name), Some(location)) => {
                let _permit = reads.permits.acquire().await.map_err(external)?;
                let (store, path) = locate(runtime, &object_url(location, name))?;
                let (start, end) = (self.start as u64, (self.start + len) as u64);
                store.get_range(&path, start..end).await?
            }
            (Data::Object(name), None) => {
                return internal_err!("{name}, an object of a shuffle with no location");
            }
        };
        if bytes.len() != len {
            return internal_err!("{} of {len} bytes of a shuffle", bytes.len());
        }
        reads.bytes.fetch_add(len, Ordering::Relaxed);
        Ok(bytes)
    }
}

/// Deletes the objects at `urls`.
pub async fn delete(runtime: &RuntimeEnv, urls: Vec<String>) -> Result<()> {
    let Some(url) = urls.first() else {
        return Ok(());
    };
    let (store, _) = locate(runtime, url)?;
    let paths: Vec<_> = urls
        .iter()
        .map(|url| Ok(locate(runtime, url)?.1))
        .collect::<Result<_>>()?;
    store
        .delete_stream(stream::iter(paths.into_iter().map(Ok)).boxed())
        .try_for_each(|_| async { Ok(()) })
        .await?;
    Ok(())
}

fn object_url(location: &str, name: &str) -> String {
    format!("{location}/{name}")
}

fn locate(runtime: &RuntimeEnv, url: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
    let url = Url::parse(url).map_err(external)?;
    let store = runtime.object_store_registry.get_store(&url)?;
    let path = Path::from_url_path(url.path()).map_err(external)?;
    Ok((store, path))
}

/// Runs `plan`, producer `number`'s, and puts its blob where `to` says.
pub(crate) async fn write(
    plan: &Arc<dyn ExecutionPlan>,
    ctx: Arc<TaskContext>,
    number: usize,
    to: &ShuffleWrite,
) -> Result<Shuffled> {
    let compression = match to.compression.as_str() {
        "lz4" => Some(CompressionType::LZ4_FRAME),
        "zstd" => Some(CompressionType::ZSTD),
        "none" => None,
        other => return plan_err!("distributed.compression is {other}, not lz4, zstd or none"),
    };
    let count = plan.output_partitioning().partition_count();
    // All at once, as a repartition buffers whichever aren't being read.
    let mut running: JoinSet<Result<(usize, Bytes)>> = JoinSet::new();
    for partition in 0..count {
        let rows = plan.execute(partition, Arc::clone(&ctx))?;
        let schema = plan.schema();
        running.spawn(async move { Ok((partition, encode(&schema, rows, compression).await?)) });
    }
    let mut partitions = vec![Bytes::new(); count];
    while let Some(done) = running.join_next().await {
        let (partition, bytes) = done.map_err(external)??;
        partitions[partition] = bytes;
    }
    let lengths: Vec<_> = partitions.iter().map(Bytes::len).collect();
    let data = match &to.location {
        Some(location) if lengths.iter().sum::<usize>() > to.inline_bytes => {
            // Another attempt at this task may order its rows, so its bytes,
            // differently. Under a name of its own, it can't replace the
            // object that these lengths describe.
            let (attempt, _) = Uuid::new_v4().as_u64_pair();
            let name = format!("{number}-{attempt:x}");
            let (store, path) = locate(&ctx.runtime_env(), &object_url(location, &name))?;
            store.put(&path, partitions.into_iter().collect()).await?;
            Data::Object(name)
        }
        _ => Data::Inline(BASE64_STANDARD.encode(partitions.concat())),
    };
    Ok(Shuffled { lengths, data })
}

/// A writer of an Arrow IPC stream, which has written the stream's schema.
fn writer(schema: &Schema, compression: Option<CompressionType>) -> Result<StreamWriter<Vec<u8>>> {
    // The default pads each column to 64 bytes, more than many hold.
    let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V5)?
        .try_with_compression(compression)?;
    Ok(StreamWriter::try_new_with_options(
        Vec::new(),
        schema,
        options,
    )?)
}

/// `rows` as an Arrow IPC stream without its schema, or nothing if there are
/// none.
async fn encode(
    schema: &SchemaRef,
    mut rows: SendableRecordBatchStream,
    compression: Option<CompressionType>,
) -> Result<Bytes> {
    let mut started = None;
    while let Some(batch) = rows.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        let (writer, _) = match &mut started {
            Some(started) => started,
            None => {
                let writer = writer(schema, compression)?;
                let schema_bytes = writer.get_ref().len();
                started.insert((writer, schema_bytes))
            }
        };
        writer.write(&compact(schema, batch)?)?;
    }
    match started {
        Some((writer, schema_bytes)) => Ok(Bytes::from(writer.into_inner()?).slice(schema_bytes..)),
        None => Ok(Bytes::new()),
    }
}

/// The batches that [`encode`] made `bytes` of.
fn decode(schema: &Schema, bytes: Bytes) -> Result<StreamReader<impl Read + use<>>> {
    let schema = writer(schema, None)?.get_ref().clone();
    let stream = Cursor::new(schema).chain(Cursor::new(bytes));
    Ok(StreamReader::try_new(stream, None)?)
}

/// `batch` without the values no row refers to. Views and dictionaries keep
/// all the values of the batch their rows were taken from, and IPC would
/// write them all, in every partition.
fn compact(schema: &SchemaRef, batch: RecordBatch) -> Result<RecordBatch> {
    let (_, columns, rows) = batch.into_parts();
    let columns = columns.iter().map(compact_column).collect::<Result<_>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &options,
    )?)
}

fn compact_column(column: &ArrayRef) -> Result<ArrayRef> {
    if let Some(dictionary) = column.as_any_dictionary_opt() {
        return Ok(garbage_collect_any_dictionary(dictionary)?);
    }
    if let Some(view) = column.as_string_view_opt() {
        return Ok(Arc::new(view.gc()));
    }
    if let Some(view) = column.as_binary_view_opt() {
        return Ok(Arc::new(view.gc()));
    }
    if !column.data_type().is_nested() {
        return Ok(Arc::clone(column));
    }
    // Such as a struct's fields, or a list's values.
    let data = column.to_data();
    let children = data
        .child_data()
        .iter()
        .map(|child| Ok(compact_column(&make_array(child.clone()))?.to_data()))
        .collect::<Result<_>>()?;
    Ok(make_array(
        data.into_builder().child_data(children).build()?,
    ))
}

/// A task's channel to the producers it reads, over their blobs. It only
/// reads: no worker is behind it.
#[derive(Clone)]
pub(crate) struct ShuffleChannel {
    /// This task's share of each stage it reads, and the stage's schema.
    stages: Arc<HashMap<usize, (ShuffleRead, SchemaRef)>>,
    reads: Arc<Reads>,
}

impl ShuffleChannel {
    pub(crate) fn new(stages: HashMap<usize, (ShuffleRead, SchemaRef)>, reads: Arc<Reads>) -> Self {
        Self {
            stages: Arc::new(stages),
            reads,
        }
    }
}

#[async_trait]
impl ChannelResolver for ShuffleChannel {
    async fn get_worker_client_for_url(&self, _: &Url) -> Result<Box<dyn WorkerChannel>> {
        Ok(Box::new(self.clone()))
    }
}

#[async_trait]
impl WorkerChannel for ShuffleChannel {
    async fn coordinator_channel(
        &mut self,
        _: HeaderMap,
        _: SetPlanRequest,
        _: BoxStream<'static, CoordinatorToWorkerMsg>,
        _: ExecutionPlanMetricsSet,
        _: &Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        internal_err!("a plan sent from a task")
    }

    async fn execute_task(
        &mut self,
        _: HeaderMap,
        request: ExecuteTaskRequest,
        _: ExecutionPlanMetricsSet,
        ctx: &Arc<TaskContext>,
    ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
        let key = request.task_key;
        let wanted = request.target_partition_start..request.target_partition_end;
        let found = self.stages.get(&key.stage_id).and_then(|(read, schema)| {
            let slice = read.producers.get(key.task_number)?;
            Some((read, schema, slice))
        });
        match found {
            // The client chose the slice. DFD choosing otherwise would read
            // other partitions' rows as these.
            Some((read, schema, slice))
                if (read.first..read.first + slice.lengths.len()) == wanted =>
            {
                Ok(slice.clone().streams(&ShuffleSource {
                    location: read.location.as_deref(),
                    schema,
                    runtime: &ctx.runtime_env(),
                    reads: &self.reads,
                }))
            }
            _ => internal_err!(
                "partitions {wanted:?} of task {} of stage {}, which this task wasn't given",
                key.task_number,
                key.stage_id
            ),
        }
    }

    async fn get_worker_info(&mut self, _: GetWorkerInfoRequest) -> Result<GetWorkerInfoResponse> {
        internal_err!("no worker behind a shuffle")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringViewArray, StructArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use object_store::memory::InMemory;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;
    use tokio::time::timeout;

    const LOCATION: &str = "memory://shuffle/stage-1";
    const PARTITIONS: usize = 8;
    /// One consumer's, of the eight.
    const SHARE: Range<usize> = 2..6;

    /// `columns`, split between `partitions` by a hash of the first.
    fn producer(columns: Vec<ArrayRef>, partitions: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let columns = columns.into_iter().enumerate();
        let batch = RecordBatch::try_from_iter(columns.map(|(i, c)| (format!("c{i}"), c)))?;
        let schema = batch.schema();
        let rows = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let hash = Partitioning::Hash(vec![col("c0", &schema)?], partitions);
        Ok(Arc::new(RepartitionExec::try_new(rows, hash)?))
    }

    fn integers(values: impl Iterator<Item = i64>) -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(values))
    }

    /// Strings in a struct, as views of one buffer.
    fn nested_strings(rows: usize) -> ArrayRef {
        let strings = (0..rows).map(|i| format!("a string too long to inline {i}"));
        let strings: ArrayRef = Arc::new(StringViewArray::from_iter_values(strings));
        let field = Field::new("string", DataType::Utf8View, false);
        Arc::new(StructArray::from(vec![(Arc::new(field), strings)]))
    }

    /// Rows of three keys, so most partitions are empty.
    fn three_keys() -> Result<Arc<dyn ExecutionPlan>> {
        let keys = integers((0..3000).map(|i| i % 3));
        producer(vec![keys, nested_strings(3000)], PARTITIONS)
    }

    /// Whose reads each take `get`.
    fn context(get: Duration) -> Arc<TaskContext> {
        let ctx = Arc::new(TaskContext::default());
        let url = Url::parse("memory://shuffle").unwrap();
        let slow = ThrottleConfig {
            wait_get_per_call: get,
            ..ThrottleConfig::default()
        };
        let store = ThrottledStore::new(InMemory::new(), slow);
        ctx.runtime_env()
            .register_object_store(&url, Arc::new(store));
        ctx
    }

    async fn written(
        plan: &Arc<dyn ExecutionPlan>,
        ctx: &Arc<TaskContext>,
        inline_bytes: usize,
    ) -> Result<Shuffled> {
        let to = ShuffleWrite {
            location: Some(LOCATION.to_string()),
            inline_bytes,
            compression: "lz4".to_string(),
        };
        write(plan, Arc::clone(ctx), 0, &to).await
    }

    fn streams(
        slice: ShuffleSlice,
        plan: &Arc<dyn ExecutionPlan>,
        ctx: &TaskContext,
        reads: &Arc<Reads>,
    ) -> Vec<BoxStream<'static, Result<RecordBatch>>> {
        slice.streams(&ShuffleSource {
            location: Some(LOCATION),
            schema: &plan.schema(),
            runtime: &ctx.runtime_env(),
            reads,
        })
    }

    /// A consumer gets the rows of its own partitions, each in its own, by
    /// way of the client or an object store.
    #[tokio::test]
    async fn a_slice_reads_its_partitions() -> Result<()> {
        let ctx = context(Duration::ZERO);
        let plan = three_keys()?;
        let mut want = vec![];
        for partition in SHARE {
            let rows = plan.execute(partition, Arc::clone(&ctx))?;
            want.push(rows.try_collect::<Vec<_>>().await?);
        }
        assert!(want.iter().any(|rows| !rows.is_empty()));

        let plan = three_keys()?;
        for (inline_bytes, by_object) in [(usize::MAX, false), (0, true)] {
            let shuffled = written(&three_keys()?, &ctx, inline_bytes).await?;
            assert_eq!(shuffled.object(LOCATION).is_some(), by_object);
            let mut got = vec![];
            for rows in streams(shuffled.slice(SHARE)?, &plan, &ctx, &Arc::default()) {
                got.push(rows.try_collect::<Vec<_>>().await?);
            }
            assert_eq!(got, want);
        }
        Ok(())
    }

    /// A task that map-lambda runs twice leaves both attempts' objects whole.
    #[tokio::test]
    async fn attempts_write_different_objects() -> Result<()> {
        let ctx = context(Duration::ZERO);
        let first = written(&three_keys()?, &ctx, 0).await?;
        let second = written(&three_keys()?, &ctx, 0).await?;
        assert_ne!(first.object(LOCATION), second.object(LOCATION));
        Ok(())
    }

    /// A partition polled once and then left, as when a client stops partway
    /// through a result, holds up neither the others of its slice nor other
    /// slices waiting for its read's permit.
    #[tokio::test]
    async fn a_partition_left_unpolled_blocks_no_other() -> Result<()> {
        let ctx = context(Duration::from_millis(50));
        let plan = producer(vec![integers(0..3000)], PARTITIONS)?;
        let shuffled = written(&plan, &ctx, 0).await?;
        let reads = Arc::new(Reads {
            permits: Semaphore::new(1),
            ..Reads::default()
        });
        let mut left = streams(shuffled.slice(0..2)?, &plan, &ctx, &reads);
        let other = streams(shuffled.slice(2..3)?, &plan, &ctx, &reads);
        assert!(left[0].next().now_or_never().is_none());

        // The other slice first: reading the rest of this one would finish the
        // read that was left, and so give back its permit.
        for rows in other.into_iter().chain(left.pop()) {
            let rows = rows.try_collect::<Vec<_>>();
            let rows = timeout(Duration::from_secs(10), rows).await;
            assert!(!rows.expect("blocked")?.is_empty());
        }
        Ok(())
    }

    /// What's written, and what the client is sent and sends on, stay near
    /// the size of the rows, however many partitions they're split between.
    #[tokio::test]
    async fn partitions_cost_little() -> Result<()> {
        let ctx = context(Duration::ZERO);
        let partitions = 1000;
        let size = |shuffled: &Shuffled| shuffled.lengths.iter().sum::<usize>();

        // Of the 90 bytes a column adds to a partition, 48 describe it, and
        // the rest are its few values.
        let columns = 16;
        let plan = producer(vec![integers(0..4000); columns], partitions)?;
        let shuffled = written(&plan, &ctx, 0).await?;
        let each = size(&shuffled) / partitions;
        assert!(each < 100 + 90 * columns, "{each} bytes a partition");
        let slice = serde_json::to_string(&shuffled.slice(998..999)?).unwrap();
        assert!(slice.len() < 60, "{slice}");

        let plan = || {
            producer(
                vec![integers(0..100_000), nested_strings(100_000)],
                partitions,
            )
        };
        let whole = producer(vec![integers(0..100_000), nested_strings(100_000)], 1)?;
        let whole = size(&written(&whole, &ctx, 0).await?);
        let split = size(&written(&plan()?, &ctx, 0).await?);
        assert!(split < 2 * whole, "{whole} bytes became {split}");
        Ok(())
    }
}
