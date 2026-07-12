package pipeline;

@FunctionalInterface
interface Retryable<R> {
	R execute() throws Exception;
}

@FunctionalInterface
interface VoidRetryable {
	void execute() throws Exception;
}

