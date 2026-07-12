package pipeline;

interface Sink<T> extends AutoCloseable {
	void write(T message);
	void flush() throws Exception;
}
