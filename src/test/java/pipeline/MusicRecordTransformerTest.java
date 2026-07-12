package pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.time.ZonedDateTime;
import org.junit.jupiter.api.Test;

import dto.MusicRecord;
import dto.MusicRecordId;
import dto.RawMusicRecord;

class MusicRecordTransformerTest {

	private final MusicRecordTransformer transformer = new MusicRecordTransformer();

	@Test
	void transformTest() {
		MusicRecordId recordId = new MusicRecordId(ZonedDateTime.parse("2026-07-11T12:00:00Z"), "DEFR32400001", "RADIO_WDR");
		RawMusicRecord rawRecord = new RawMusicRecord(recordId, 200L, 50_000L);

		MusicRecord result = transformer.transform(rawRecord);

		long expectedTotalSeconds = 200L * 50_000L;
		assertNotNull(result);
		assertEquals(expectedTotalSeconds, result.listenedSeconds());
		assertEquals(recordId, result.musicRecordId());
	}
}