package pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dto.EnrichedMusicRecord;
import dto.MusicRecordId;

class MusicDataPipelineIntegrationTest {

	@Test
	void testPipeline(@TempDir Path tempDir)
		throws Exception {

		Path sourceCsv = tempDir.resolve("radio_plays_input.csv");
		Path invalidDlqFile = tempDir.resolve("invalid_records_dlq.json");
		Path processingDlqFile = tempDir.resolve("processing_failures_dlq.json");

		String timestampStr = "2026-07-12T12:00:00Z";
		String isrcCode = "USRC17607839";
		String stationId = "RADIO_WDR";

		try (BufferedWriter writer = Files.newBufferedWriter(sourceCsv, StandardCharsets.UTF_8)) {
			writer.write("timestamp,isrc_code,station_id,duration_seconds,listener_count");
			writer.newLine();
			writer.write(timestampStr + "," + isrcCode + "," + stationId + ",200,50000");
			writer.newLine();
			writer.write(timestampStr + "," + isrcCode + "," + stationId + ",200,50000");
			writer.newLine();
			writer.write("2026-07-12T12:00:00Z,invalidISRC,RADIO_WDR,180,10000");
			writer.newLine();
		}

		DatabaseRepository dbRepository = new InMemoryDatabaseRepository();

		MusicDataPipeline pipeline = new MusicDataPipeline(List.of(sourceCsv.toString()), invalidDlqFile.toString(),
			processingDlqFile.toString(), dbRepository,true
		);

		pipeline.start();

		TimeUnit.MILLISECONDS.sleep(1200);
		pipeline.close();

		assertEquals(1, dbRepository.size());

		MusicRecordId targetId = new MusicRecordId(ZonedDateTime.parse(timestampStr), isrcCode, stationId);
		EnrichedMusicRecord recordInDb = dbRepository.findById(targetId);

		assertNotNull(recordInDb);

		long expectedListenedSeconds = 200L * 50_000L;

		assertEquals(expectedListenedSeconds, recordInDb.musicRecord().listenedSeconds());

		assertEquals("someAuthor", recordInDb.author());
		assertEquals("someProducer", recordInDb.producer());
		assertEquals(2000, recordInDb.releaseYear());

		assertTrue(Files.exists(invalidDlqFile));
		List<String> invalidDlqLines = Files.readAllLines(invalidDlqFile);
		assertEquals(1, invalidDlqLines.size());
		assertTrue(invalidDlqLines.get(0).contains("invalidISRC"));
	}
}