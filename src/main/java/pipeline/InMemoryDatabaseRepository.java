package pipeline;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import dto.EnrichedMusicRecord;
import dto.MusicRecordId;

class InMemoryDatabaseRepository implements DatabaseRepository {

	private final Map<MusicRecordId, EnrichedMusicRecord> table = new ConcurrentHashMap<>();

	@Override
	public void upsertBatch(List<EnrichedMusicRecord> batch) {
		if (batch == null) return;
		for (EnrichedMusicRecord record : batch) {
			table.putIfAbsent(record.musicRecord().musicRecordId(), record);
		}
	}

	@Override
	public EnrichedMusicRecord findById(MusicRecordId id) {
		return table.get(id);
	}

	@Override
	public int size() {
		return table.size();
	}

}