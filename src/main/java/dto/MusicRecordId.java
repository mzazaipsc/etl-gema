package dto;

import java.time.ZonedDateTime;

public record MusicRecordId(ZonedDateTime timestamp, String isrcCode, String stationId) {}