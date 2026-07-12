package pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.*;

import java.time.ZonedDateTime;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import dto.EnrichedMusicRecord;
import dto.MusicRecord;
import dto.MusicRecordId;
import dto.RawMusicRecord;

@ExtendWith(MockitoExtension.class)
class MusicRecordProcessorTest {

	@Mock
	private Sink<EnrichedMusicRecord> mockDbSink;

	private Cache<MusicRecordId, EnrichedMusicRecord> testCache;
	private MusicRecordTransformer transformer;
	private MusicRecordProcessor processor;

	private RawMusicRecord rawRecord;
	private MusicRecordId recordId;

	@BeforeEach
	void setUp() {
		transformer = new MusicRecordTransformer();
		testCache = Caffeine.newBuilder().build();

		processor = new MusicRecordProcessor(
			transformer, testCache, mockDbSink, 3, 10L, 0.0, 0L
		);

		recordId = new MusicRecordId(ZonedDateTime.parse("2026-07-11T12:00:00Z"), "USRC17607839", "STATION_A");
		rawRecord = new RawMusicRecord(recordId, 180L, 10_000L);
	}

	@Test
	void testInsertedToCacheOnMiss() throws Exception {

		processor.process(rawRecord);


		EnrichedMusicRecord cachedResult = testCache.getIfPresent(recordId);

		assertNotNull(cachedResult);
		assertEquals("someAuthor", cachedResult.author());

		verify(mockDbSink, times(1)).write(cachedResult);
	}

	@Test
	void testOnCacheHitWillUseCachedResult() throws Exception {

		MusicRecord basicRecord = transformer.transform(rawRecord);

		EnrichedMusicRecord preCalculated = new EnrichedMusicRecord(basicRecord, "CachedArtist", "CachedProducer", 2024);
		testCache.put(recordId, preCalculated);
		processor.process(rawRecord);

		verify(mockDbSink, times(1)).write(any(EnrichedMusicRecord.class));
	}
}