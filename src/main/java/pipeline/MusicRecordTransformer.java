package pipeline;

import dto.MusicRecord;
import dto.RawMusicRecord;

class MusicRecordTransformer {
	public MusicRecord transform(RawMusicRecord raw) {
		long listenedSeconds = raw.durationSeconds() * raw.listenerCount();
		return new MusicRecord(raw.musicRecordId(), listenedSeconds);
	}
}
