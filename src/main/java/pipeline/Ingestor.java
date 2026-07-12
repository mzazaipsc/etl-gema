package pipeline;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class Ingestor<T> {

	private final Logger log = LoggerFactory.getLogger(Ingestor.class);

	private final List<IngestionSource<T>> ingestionSources;
	private final LinkedBlockingQueue<Optional<T>> ingestedEvents;
	private final ExecutorService executor;
	private final int maxPendingEvents;
	private final AtomicInteger runningIngestions;
	private final AtomicInteger exhaustedIngestions;

	private final AtomicBoolean closed = new AtomicBoolean(false);
	private final AtomicBoolean running = new AtomicBoolean(false);

	private Ingestor(Builder<T> builder) {

		this.ingestionSources = new ArrayList<>(builder.ingestionSources);

		this.maxPendingEvents = builder.maxPendingEvents;
		this.ingestedEvents = new LinkedBlockingQueue<>(this.maxPendingEvents);
		this.runningIngestions = new AtomicInteger(ingestionSources.size());
		this.exhaustedIngestions = new AtomicInteger(0);
		this.executor = builder.executor != null ? builder.executor : Executors.newVirtualThreadPerTaskExecutor();
	}

	public static class Builder<T> {
		private final List<IngestionSource<T>> ingestionSources = new ArrayList<>();
		private ExecutorService executor;
		private int maxPendingEvents = Integer.MAX_VALUE;

		public Builder<T> addIngestionSource(IngestionSource<T> source) {
			if (source != null) {
				this.ingestionSources.add(source);
			}
			return this;
		}

		public Builder<T> executor(ExecutorService executor) {
			this.executor = executor;
			return this;
		}

		public Builder<T> maxPendingEvents(int maxPendingEvents) {
			this.maxPendingEvents = maxPendingEvents;
			return this;
		}

		public Ingestor<T> build() {
			return new Ingestor<>(this);
		}
	}

	public static <T> Builder<T> builder() {
		return new Builder<>();
	}

	public void start() {
		if (this.running.compareAndSet(false, true)) {
			ingestionSources.forEach(this::ingestFromSource);
		}
	}

	public void close() {
		if (this.closed.compareAndSet(false, true)) {
			executor.shutdown();
			try {
				// Poison pill
				ingestedEvents.put(Optional.empty());
				boolean shutdown = executor.awaitTermination(100, TimeUnit.MILLISECONDS);
				if (!shutdown) {
					executor.shutdownNow();
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
		// We only switch after we shutdown the executor to prevent starting before complete closing.
		running.set(false);
	}

	private void ingestFromSource(IngestionSource<T> ingestionSource) {
		executor.execute(() -> {
			try {
				ingestionSource.open();
			} catch (Exception e) {
				log.error("Error opening ingestion source {}", ingestionSource, e);
				runningIngestions.decrementAndGet();
				return;
			}
			while (!this.closed.get()) {
				var event = ingestionSource.next();
				if (event.isPresent()) {
					try {
						ingestedEvents.put(event);
					} catch (InterruptedException e) {
						Thread.currentThread().interrupt();
						break;
					}
				} else {
					exhaustedIngestions.incrementAndGet();
					log.debug("Closing ingestion source as it has no more data.");
					break;
				}
			}
			try {
				ingestionSource.close();
			} catch (Exception e) {
				log.error("Error closing ingestion source", e);
			} finally {
				runningIngestions.decrementAndGet();
			}
			if (runningIngestions.get() <= 0) {
				close();
			}
		});
	}

	public Optional<T> next() throws InterruptedException {
		if (this.closed.get()) {
			return Optional.empty();
		}
		return ingestedEvents.take();
	}

	public boolean isEmpty() {
		return exhaustedIngestions.get() == ingestionSources.size();
	}

	public int remainingIngestions() {
		return ingestionSources.size() - exhaustedIngestions.get();
	}

	public int maxPendingEvents() {
		return maxPendingEvents;
	}

}