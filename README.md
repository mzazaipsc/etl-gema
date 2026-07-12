# Radio Station Batch Processing Pipeline

This project implements a concurrent batch-processing pipeline for radio station play logs.

The architechture is based on a pluggable, extendible, and highly configurable custom ingestion frameowrk that allows injection of any multiple data sources (IngestionSource) and outputs (Sinks) that can be configured and run in parallel.

The implementation focuses on showing the intended architecture and processing concepts clearly: concurrent and lock-free streaming ingestion, bounded memory usage (backpressure), batching, retry handling, dead-letter queues, observability, and persistence.

---

## Architecture Overview

Before diving into the Music specific pipeline, let's review the generic components:

1. **`IngestionSource<T>`**: A generic interface for ingesting data from a data source. This code provides one implementation that reads CSV files (`CSVIngestionSource`).

2. **`Parser`**: A generic interface for parsing data from a data source. This code provides one implementation that parses CSV files (`CSVToMusicRecordParser`).

3. **`Ingestor<T>`**: A runtime component that coordinates the ingestion of data from one or multiple `IngestionSource`s (Push) and allows the consumption of the data in a streaming fashion (Pull).

4. **`Sink<T>`**: A generic interface for outputting data to a data sink. This code provides one implementation that outputs the data in batches with configurable delay and size. The sink allows the injection of a batch consumer for handling ready batches.
To build a data (batch/stream) processing pipeline, the components can be chained together like this:

5. **`BatchAccumulator<T>`**: A helper component that accumulates items in batches of a configured size or flush interval. It is used by the `Sink` to accumulate items before flushing them to the sink's consumer.

```mermaid
flowchart LR

    subgraph Ingestion
        S1[IngestionSource<T> #1]
        S2[IngestionSource<T> #2]
        SN[IngestionSource<T> #N]

        S1 --> ING
        S2 --> ING
        SN --> ING
    end

    ING[Ingestor<T>]

    ING -- next() --> PROC[Consumer / Processor]

    PROC -. concurrent processing .-> PROC

    subgraph Sinks
        K1[Sink<T> #1]
        K2[Sink<T> #2]
        KN[Sink<T> #N]
    end

    PROC --> K1
    PROC --> K2
    PROC --> KN
```

### Music Pipeline

To acheive the batch processing of radio play log, a MusicDataPipeline composes a CSV processing pipeline that validates ingested records from the provided CSV file(s), enriches them through API calls (simulated, more below on this), and persist them to an implementaion of DatabaseRepository interface (we only provide here an in memory implementation for the seek of this coding challange, but a production oreinted system might use a durable alternative such as postgresql, mongodb or any other)

    CSV Input Files
          |
          v
    CSVIngestionSource
          |
          v
    CSVToMusicRecordParser ---- invalid rows ----> Invalid Records Sink (DLQ)
          |
          v
    Ingestor with bounded pending work
          |
          v
    MusicRecordProcessor
          |
          +--> MusicRecordTransformer
          |         |
          |         v
          |   listened_seconds calculation
          |
          +--> Work-Catalog enrichment
          |         |
          |         v
          |   enrichment cache
          |
          +--> retry handling
          |
          +---- failures -----------> Processing Failures Sink (DLQ)
          |
          v
    Batched database sink
          |
          v
    DatabaseRepository (OR DLQ if error encountered)
          |
          v
    Database / persistence layer


### Workflow

- `CSVIngestionSource` reads the CSV file sequentially in a background thread managed by the `Ingestor`, validates records syntactically (i.e. correct data types, etc.) and if valid pushes the parsed results to a shared `LinkedBlockingQueue` with a fixed size (Backpressure), acting as a buffer between the producer (ingestion) and the consumer (processing), otherwise, the invalid records are logged into a dedicated Dead Letter Queue (DLQ) Sink.

- The Consumer/Processor pulls records from the `Ingestor` on its own pace, providing the ingestion pace never overwhelms memory and adapts the speed of the processing layer. Pulled records are forwarded to handling concurrently:
    1. Transformation.
    2. Enrichment (via Work-Catalog enrichment).
    3. Persistence (via DatabaseRepository).

### Implementation Notes

- To acheive highest performance and scalabilty, we use Java Virtual Threads to run the Ingestion and Processing pipelines concurrently, and VirtualThreadPerTaskExecutor to run the record processing concurrently.

- The pipeline uses constants to encode configurations for the pipeline (batch size, bathcing delay, max pending ingested records, etc.). In a real world implementation, a more mature option can be used e.g. Spring Config along with Kubernetes ConfigMaps to allow injectable configs.

- To acheive high throughput and low memory usage, we use a BatchedSink with BatchAccumulator that accumulates items in batches of a configured size or flush interval. This is especially useful when Sink is used as a DQL, where a failure is pushed to the internal memory of the Sink, without needing to wait for durability. The Sink later flushes batches to the filesystem without blocking the hot path.

- An in memory cache (`Caffeine`) is used to store the results of the Work-Catalog enrichment, to avoid redundant API calls. A distributed workload might choose a more appropriate caching system like Infinispan or Redis.

- The **Enrichement** and **Persistence** steps are only simulated to show the intent of the processing, where the enrichment is just "faking" an external API call, and the persistence is using an in memory database repository (an in memory implementation of the more generic `DatabaseRepository`).

- **Observability** is provided through Structured Logging, Dead Letter Queues. Some other metrics (e.g. empty ingestion sources) can easily be exposed with production oreinted solutions like Micrometer + Prometheus + Grafana, etc.

- Many of the used approaches (Backoff retry, backpressure, durability, observability, etc.) are implemented here as an approximation and aim to demonstrate the intent and the techniques used in real world production grade stream/batch processing pipelines, and not to be extensive or production ready themselves.

- Given the concurrent nature of the system, edge cases can occur (race conditions, etc.) that are not fully handled here to avoid unnecessary complexity. A production system would need to handle these cases more robustly.

- This implementation is mostly lock-free in the sense that it tries to avoid using locks for thread synchronization. This is achieved by using `LinkedBlockingQueue` for the shared buffer between the ingestion and processing pipelines, and by using CAS (Compare-And-Swap) operations for state management, e.g. in the Ingestor. The choice of `LinkedBlockingQueue` is mainly because of its blocking nature that makes it straight forward to implement backpressure.