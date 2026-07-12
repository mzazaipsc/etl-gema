package pipeline;

import java.util.List;
import dto.EnrichedMusicRecord;
import dto.MusicRecordId;

interface DatabaseRepository {
	void upsertBatch(List<EnrichedMusicRecord> batch);
	EnrichedMusicRecord findById(MusicRecordId id);
	int size();
}