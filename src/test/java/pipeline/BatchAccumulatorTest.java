package pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.Test;

class BatchAccumulatorTest {

	@Test
	void testNextBatchWhenSizeIsReached() {

		BatchAccumulator<String> accumulator = new BatchAccumulator<>(3, Duration.ofSeconds(30));

		accumulator.add("1");
		accumulator.add("2");
		accumulator.add("3");

		List<String> resultBatch = accumulator.nextBatch();

		assertEquals(3, resultBatch.size());
		assertEquals("1", resultBatch.get(0));
		assertEquals("2", resultBatch.get(1));
		assertEquals("3", resultBatch.get(2));
	}

	@Test
	void testNextBatchWhenDelayIsReached() {

		BatchAccumulator<String> accumulator = new BatchAccumulator<>(100, Duration.ofMillis(50));

		accumulator.add("1");
		List<String> resultBatch = accumulator.nextBatch();
		assertEquals(1, resultBatch.size());
		assertEquals("1", resultBatch.get(0));
	}

	@Test
	void testDrain() {
		CountDownLatch countDownLatch = new CountDownLatch(1);

		BatchAccumulator<String> accumulator = new BatchAccumulator<>(100, Duration.ofHours(50));

		try (ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor()) {
			accumulator.add("1");
			executorService.execute(() -> {
				try {
					countDownLatch.await();
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			});

			executorService.execute(() -> {
				accumulator.drain();
				countDownLatch.countDown();
			});
		}
		List<String> resultBatch = accumulator.nextBatch();
		assertEquals(1, resultBatch.size());
		assertEquals("1", resultBatch.get(0));
	}
}