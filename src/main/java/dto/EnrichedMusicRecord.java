package dto;

public record EnrichedMusicRecord(MusicRecord musicRecord, String author, String producer, int releaseYear) {}
