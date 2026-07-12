	package dto;

	public record RawMusicRecord(
		MusicRecordId musicRecordId,
		long durationSeconds,
		long listenerCount
	) {

	}
