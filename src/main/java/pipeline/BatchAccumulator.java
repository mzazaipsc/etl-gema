package pipeline;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

class BatchAccumulator<T> {

	private final LinkedBlockingQueue<Optional<T>> inQueue = new LinkedBlockingQueue<>();

	private final int batchSize;
	private final Duration maxWaitTime;

	private volatile boolean closed = false;

	private final ReentrantReadWriteLock closeLock = new ReentrantReadWriteLock();

	public BatchAccumulator(int batchSize, Duration maxWaitTime) {
		this.batchSize = batchSize;
		this.maxWaitTime = maxWaitTime;
	}

	public boolean add(T item) {
		closeLock.readLock().lock();
		try {
			if (!closed) {
				return inQueue.offer(Optional.of(item));
			}
			return false;
		} finally {
			closeLock.readLock().unlock();
		}
	}

	// nextBatch is not synched, because this is MPSC
	public List<T> nextBatch() {
		if (closed) {
			return drainQueue();
		}
		List<T> batch = new ArrayList<>();
		long startTime = System.nanoTime();
		long remainingTime = maxWaitTime.toNanos();
		while (true) {
			try {
				var item = inQueue.poll(remainingTime, TimeUnit.NANOSECONDS);
				remainingTime = maxWaitTime.toNanos() - (System.nanoTime() - startTime);
				if (item != null) {
					if (item.isPresent()) {
						batch.add(item.get());
					} else {
						batch.addAll(drainQueue());
						return batch;

					}
				}
				if (batch.isEmpty()) {
					remainingTime = maxWaitTime.toNanos();
					startTime = System.nanoTime();
				} else if (remainingTime <= 0 || batch.size() >= batchSize) {
					return batch;
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				// Drain before exiting
				close();
			}
		}
	}

	public void close() {
		closeLock.writeLock().lock();
		try {
			drain();
			closed = true;
		} finally {
			closeLock.writeLock().unlock();
		}
	}

	private List<T> drainQueue() {
		var drained = new ArrayList<Optional<T>>();
		inQueue.drainTo(drained);
		// We filter to isPresent to avoid Optional.empty() that might be pushed just now by close() or drain()
		return drained.stream().filter(Optional::isPresent).map(Optional::get).toList();
	}

	public void drain() {
		inQueue.offer(Optional.empty());
	}
}