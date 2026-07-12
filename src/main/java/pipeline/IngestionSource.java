package pipeline;

import java.util.Optional;

interface IngestionSource<T> extends AutoCloseable {
	void open() throws Exception;
	Optional<T> next();
}

