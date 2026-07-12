package pipeline;

import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class BatchedSink<T> implements Sink<T> {

	private static final Logger log = LoggerFactory.getLogger(BatchedSink.class);
	private final BatchAccumulator<T> batchAccumulator;
	private final Consumer<List<T>> batchConsumer;
	private volatile boolean closed = false;

	private final Thread writeThread;


	BatchedSink(Consumer<List<T>> batchConsumer, int batchSize, Duration flushDelay) {
		this.batchConsumer = batchConsumer;
		this.batchAccumulator = new BatchAccumulator<>(batchSize, flushDelay);
		writeThread = Thread.ofVirtual().start(this::startFlushLoop);
	}

	@Override
	public void write(T message) {
		this.batchAccumulator.add(message);

	}

	private void startFlushLoop() {
		while (true) {
			var batch = batchAccumulator.nextBatch();
			if (batch.isEmpty()) {
				// Accumulator is closed
				break;
			}
			batchConsumer.accept(batch);
			if (closed) {
				break;
			}
		}
	}

	@Override
	public void flush() {
		batchAccumulator.drain();
	}

	@Override
	public void close() {
		batchAccumulator.close();
		closed = true;
		writeThread.interrupt();
		try {
			writeThread.join();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			log.debug("Interrupted while waiting for the sink to close");
		}
	}
}
