package pipeline;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class RetryHandler {
	private static final Logger log = LoggerFactory.getLogger(RetryHandler.class);

	public static void retryWithBackoff(Runnable action, int maxAttempts, long baseDelayMs) throws Exception {
		retryWithBackoff(() -> {
			action.run();
			return null;
		}, maxAttempts, baseDelayMs);
	}

	public static <R> R retryWithBackoff(Retryable<R> action, int maxAttempts, long baseDelayMs) throws Exception {
		int attempts = 0;
		while (true) {
			try {
				attempts++;
				return action.execute();
			} catch (Exception e) {
				if (attempts >= maxAttempts) {
					throw e;
				}
				long delay = baseDelayMs * (long) Math.pow(2, attempts - 1);
				log.atDebug()
					.addKeyValue("attempt", attempts)
					.addKeyValue("maxAttempts", maxAttempts)
					.addKeyValue("delayMs", delay)
					.setCause(e)
					.log("Attempt failed. Retrying after delay.");
				TimeUnit.MILLISECONDS.sleep(delay);
			}
		}
	}
}