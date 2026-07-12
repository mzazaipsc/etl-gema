package pipeline;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import dto.EnrichedMusicRecord;
import dto.MusicRecordId;
import dto.RawMusicRecord;

public class MusicDataPipeline implements AutoCloseable {

	private static final Logger log = LoggerFactory.getLogger(MusicDataPipeline.class);

	private static final int INGESTOR_MAX_PENDING_EVENTS = 5000;
	private static final int DLQ_SINK_BATCH_SIZE = 100;
	private static final Duration DLQ_SINK_FLUSH_INTERVAL = Duration.ofSeconds(5);
	private static final int DB_SINK_BATCH_SIZE = 500;
	private static final Duration DB_SINK_FLUSH_INTERVAL = Duration.ofSeconds(2);
	private static final int CACHE_MAX_SIZE = 50_000;
	private static final Duration CACHE_TTL = Duration.ofMinutes(10);

	private static final int MAX_RETRY_ATTEMPTS = 3;
	private static final long RETRY_BASE_DELAY_MS = 100;
	private static final double SIMULATED_API_FAILURE_RATE = 0.05;
	private static final long SIMULATED_API_LATENCY_MS = 100;
	private static final long SIMULATED_DB_LATENCY_MS = 50;
	private static final long WORKER_SHUTDOWN_TIMEOUT_SECONDS = 5;

	private final Ingestor<RawMusicRecord> ingestor;

	private final Sink<EnrichedMusicRecord> dbSink;
	private final Sink<String> invalidRecordsDLQSink;
	private final Sink<String> failedDLQSink;

	private final ExecutorService pipelineExecutor;
	private final ExecutorService recordWorkerExecutor;
	private final MusicRecordProcessor recordProcessor;

	private final String invalidRecordsDLQFile;
	private final String failedDlqFile;
	private final boolean concurrentProcessing;

	private final DatabaseRepository databaseRepository;

	private BufferedWriter invalidRecordsDLQWriter;
	private BufferedWriter failedDLQWriter;

	public MusicDataPipeline(
		List<String> csvPaths, String invalidRecordsDLQFile, String failedDlqFile,
		DatabaseRepository databaseRepository, boolean concurrentProcessing
	) {
		this.invalidRecordsDLQFile = invalidRecordsDLQFile;
		this.failedDlqFile = failedDlqFile;
		this.concurrentProcessing = concurrentProcessing;
		this.databaseRepository = databaseRepository;
		this.invalidRecordsDLQSink =
			new BatchedSink<>(this::writeErrorsToFile, DLQ_SINK_BATCH_SIZE, DLQ_SINK_FLUSH_INTERVAL);
		this.failedDLQSink =
			new BatchedSink<>(this::writeProcessingFailuresToFile, DLQ_SINK_BATCH_SIZE, DLQ_SINK_FLUSH_INTERVAL);
		this.dbSink = new BatchedSink<>(this::writeToDatabase, DB_SINK_BATCH_SIZE, DB_SINK_FLUSH_INTERVAL);

		Cache<MusicRecordId, EnrichedMusicRecord> enrichmentCache =
			Caffeine.newBuilder().expireAfterWrite(CACHE_TTL).maximumSize(CACHE_MAX_SIZE).build();

		this.recordProcessor =
			new MusicRecordProcessor(new MusicRecordTransformer(), enrichmentCache, this.dbSink, MAX_RETRY_ATTEMPTS,
				RETRY_BASE_DELAY_MS, SIMULATED_API_FAILURE_RATE, SIMULATED_API_LATENCY_MS);

		var builder = Ingestor.<RawMusicRecord>builder().maxPendingEvents(INGESTOR_MAX_PENDING_EVENTS);
		var parser = new CSVToMusicRecordParser();

		for (String path : csvPaths) {
			builder.addIngestionSource(new CSVIngestionSource<>(path, parser, invalidRecordsDLQSink));
		}

		this.ingestor = builder.build();
		this.pipelineExecutor = Executors.newVirtualThreadPerTaskExecutor();
		this.recordWorkerExecutor = Executors.newVirtualThreadPerTaskExecutor();
	}

	public void start() throws IOException {
		failedDLQWriter = new BufferedWriter(new FileWriter(failedDlqFile, true));
		invalidRecordsDLQWriter = new BufferedWriter(new FileWriter(invalidRecordsDLQFile, true));
		ingestor.start();
		pipelineExecutor.execute(this::processingLoop);
	}

	private void processingLoop() {
		try {
			while (true) {
				Optional<RawMusicRecord> recordOpt = ingestor.next();
				if (recordOpt.isEmpty()) {
					break;
				}
				RawMusicRecord rawRecord = recordOpt.get();

				if (concurrentProcessing) {
					recordWorkerExecutor.execute(() -> process(rawRecord));
				} else {
					process(rawRecord);
				}
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} finally {
			close();
		}
	}

	private void process(RawMusicRecord rawRecord) {
		try {
			recordProcessor.process(rawRecord);
		} catch (Exception e) {
			log.atError()
				.addKeyValue("recordId", rawRecord.musicRecordId())
				.setCause(e)
				.log("Record processing failed after retries.");
			logToProcessingDLQ(e, rawRecord);
		}
	}

	private void writeToDatabase(List<EnrichedMusicRecord> batch) {
		try {
			RetryHandler.retryWithBackoff(() -> databaseRepository.upsertBatch(batch), MAX_RETRY_ATTEMPTS,
				RETRY_BASE_DELAY_MS);
			TimeUnit.MILLISECONDS.sleep(SIMULATED_DB_LATENCY_MS);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			log.atDebug().setCause(e).log("Interrupted while waiting for records to be written to the database.");
		} catch (Exception e) {
			// log to DLQ for later retry
		}
	}

	private void logToProcessingDLQ(Exception e, RawMusicRecord record) {
		var json = new JSONObject().put("error_message", e.getMessage())
			.put("failure_timestamp", ZonedDateTime.now().toString())
			.put("record_id", record.musicRecordId().toString())
			.put("raw_payload", record.toString());
		failedDLQSink.write(json.toString());
	}

	private void writeErrorsToFile(List<String> errorJsonBatch) {
		writeBatchToFile(invalidRecordsDLQWriter, invalidRecordsDLQFile, errorJsonBatch);
	}

	private void writeProcessingFailuresToFile(List<String> errorJsonBatch) {
		writeBatchToFile(failedDLQWriter, failedDlqFile, errorJsonBatch);
	}

	private void writeBatchToFile(BufferedWriter writer, String filePath, List<String> batch) {
		try {
			for (String jsonError : batch) {
				writer.write(jsonError);
				writer.newLine();
			}
			writer.flush();
		} catch (IOException e) {
			log.atError().addKeyValue("filePath", filePath).setCause(e).log("Failed to flush batch to file.");
		}
	}

	@Override
	public void close() {
		try {
			ingestor.close();
			recordWorkerExecutor.shutdown();
			if (!recordWorkerExecutor.awaitTermination(WORKER_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
				recordWorkerExecutor.shutdownNow();
			}
			dbSink.close();
			invalidRecordsDLQSink.close();
			failedDLQSink.close();
			if (invalidRecordsDLQWriter != null) {
				invalidRecordsDLQWriter.close();
			}
			if (failedDLQWriter != null) {
				failedDLQWriter.close();
			}
			pipelineExecutor.shutdown();
		} catch (Exception e) {
			log.atError().setCause(e).log("Error while closing pipeline.");
		}
	}
}