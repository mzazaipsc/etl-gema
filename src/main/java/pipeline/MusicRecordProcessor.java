package pipeline;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import com.github.benmanes.caffeine.cache.Cache;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import dto.EnrichedMusicRecord;
import dto.MusicRecord;
import dto.MusicRecordId;
import dto.RawMusicRecord;

class MusicRecordProcessor {
	private static final Logger log = LoggerFactory.getLogger(MusicRecordProcessor.class);

	private final MusicRecordTransformer transformer;
	private final Cache<MusicRecordId, EnrichedMusicRecord> enrichmentCache;
	private final Sink<EnrichedMusicRecord> dbSink;

	private final int maxRetryAttempts;
	private final long retryBaseDelayMs;
	private final double apiFailureRate;
	private final long apiLatencyMs;

	public MusicRecordProcessor(
		MusicRecordTransformer transformer, Cache<MusicRecordId, EnrichedMusicRecord> enrichmentCache,
		Sink<EnrichedMusicRecord> dbSink, int maxRetryAttempts, long retryBaseDelayMs, double apiFailureRate,
		long apiLatencyMs
	) {
		this.transformer = transformer;
		this.enrichmentCache = enrichmentCache;
		this.dbSink = dbSink;
		this.maxRetryAttempts = maxRetryAttempts;
		this.retryBaseDelayMs = retryBaseDelayMs;
		this.apiFailureRate = apiFailureRate;
		this.apiLatencyMs = apiLatencyMs;
	}

	public void process(RawMusicRecord rawRecord) throws Exception {

		MusicRecord transformed = transformer.transform(rawRecord);
		MusicRecordId recordId = transformed.musicRecordId();

		EnrichedMusicRecord enriched = enrichmentCache.getIfPresent(recordId);

		if (enriched == null) {
			enriched = RetryHandler.retryWithBackoff(() -> enrichWithCatalogApi(transformed), maxRetryAttempts,
				retryBaseDelayMs);
			enrichmentCache.put(recordId, enriched);
		} else {
			log.atDebug().addKeyValue("recordId", recordId).log("Cache hit. Skipping API enrichment.");
		}
		dbSink.write(enriched);
	}

	private EnrichedMusicRecord enrichWithCatalogApi(MusicRecord musicRecord) throws InterruptedException, IOException {
		if (Math.random() < apiFailureRate) {
			throw new IOException("Work-Catalog API temporarily unavailable");
		}
		TimeUnit.MILLISECONDS.sleep(apiLatencyMs);
		return new EnrichedMusicRecord(musicRecord, "someAuthor", "someProducer", 2000);
	}
}