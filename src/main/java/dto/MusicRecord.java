package dto;

// The transformed record
public record MusicRecord(
	MusicRecordId musicRecordId, long listenedSeconds
) {}
