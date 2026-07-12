package pipeline;

import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.regex.Pattern;

import org.apache.commons.csv.CSVRecord;

import dto.MusicRecordId;
import dto.RawMusicRecord;

class CSVToMusicRecordParser implements Parser<RawMusicRecord, CSVRecord> {

	private static final Pattern ISRC_PATTERN = Pattern.compile("^[A-Z]{2}[A-Z0-9]{3}\\d{7}$");

	private String parseNonEmpty(String value) {
		if (value == null || value.isBlank()) {
			throw new IllegalArgumentException("Value cannot be null or blank");
		}
		return value;
	}

	private ZonedDateTime parseTimestamp(String value) {
		String str = parseNonEmpty(value);
		try {
			return ZonedDateTime.parse(str);
		} catch (DateTimeParseException e) {
			throw new IllegalArgumentException("Invalid timestamp: " + str, e);
		}
	}

	private Long parseNumber(String value) throws IllegalArgumentException {
		String str = parseNonEmpty(value);
		try {
			return Long.parseUnsignedLong(str);
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(value + " is not a positive number", e);
		}
	}

	private String parseIscr(String value) {
		String str = parseNonEmpty(value);
		if (ISRC_PATTERN.matcher(str).matches()) {
			return str;
		}
		throw new IllegalArgumentException(value + " is not a valid ISRC");
	}

	public RawMusicRecord parse(CSVRecord record) throws IllegalArgumentException {
		ZonedDateTime timestamp = parseTimestamp(record.get("timestamp"));
		var isrcCode = parseIscr(record.get("isrc_code"));
		var stationId = parseNonEmpty(record.get("station_id"));
		var durationSeconds = parseNumber(record.get("duration_seconds"));
		var listenerCount = parseNumber(record.get("listener_count"));
		return new RawMusicRecord(new MusicRecordId(timestamp, isrcCode, stationId), durationSeconds, listenerCount);
	}
}
