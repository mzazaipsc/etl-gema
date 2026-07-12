package pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import java.time.ZonedDateTime;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import dto.RawMusicRecord;

@ExtendWith(MockitoExtension.class)
class CSVToMusicRecordParserTest {

	private CSVToMusicRecordParser parser;

	@Mock
	private CSVRecord mockRecord;

	@BeforeEach
	void setUp() {
		parser = new CSVToMusicRecordParser();
	}

	@Test
	void testParseValidRecord() {

		when(mockRecord.get("timestamp")).thenReturn("2026-01-15T08:30:00Z");
		when(mockRecord.get("isrc_code")).thenReturn("USRC17607839");
		when(mockRecord.get("station_id")).thenReturn("RADIO_WDR");
		when(mockRecord.get("duration_seconds")).thenReturn("245");
		when(mockRecord.get("listener_count")).thenReturn("150000");

		RawMusicRecord result = parser.parse(mockRecord);

		assertNotNull(result);
		assertEquals("USRC17607839", result.musicRecordId().isrcCode());
		assertEquals("RADIO_WDR", result.musicRecordId().stationId());
		assertEquals(ZonedDateTime.parse("2026-01-15T08:30:00Z"), result.musicRecordId().timestamp());
		assertEquals(245L, result.durationSeconds());
		assertEquals(150000L, result.listenerCount());
	}

	@Test
	void testParseInvalidISRC() {
		when(mockRecord.get("timestamp")).thenReturn("2026-01-15T08:30:00Z");
		when(mockRecord.get("isrc_code")).thenReturn("invalidISRC");

		IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> {
			parser.parse(mockRecord);
		});
		assertTrue(exception.getMessage().contains("is not a valid ISRC"));
	}

	@Test
	void testParseInvalidTimestamp() {
		when(mockRecord.get("timestamp")).thenReturn("invalid");

		IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> {
			parser.parse(mockRecord);
		});
		assertTrue(exception.getMessage().contains("Invalid timestamp"));
	}
}