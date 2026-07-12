package pipeline;

@FunctionalInterface
interface Parser<T, E> {
	T parse(E in) throws IllegalArgumentException;
}