package pipeline;

import java.io.FileReader;
import java.io.IOException;
import java.io.Reader;
import java.time.ZonedDateTime;
import java.util.Optional;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// pipeline.IngestionSource impls are not thread-safe, nor its fields need to be volatile, as they are only used by the single-threaded pipeline.Ingestor
class CSVIngestionSource<T> implements IngestionSource<T> {

	private static final Logger log = LoggerFactory.getLogger(CSVIngestionSource.class);

	private final String path;
	private final Sink<String> failureSink;

	private Reader reader;
	private CSVParser csvParser;
	private final Parser<T, CSVRecord> parser;
	private boolean open;

	CSVIngestionSource(String path, Parser<T, CSVRecord> parser) {
		this(path, parser, null);
	}

	CSVIngestionSource(String path, Parser<T, CSVRecord> parser, Sink<String> failureSink) {
		this.path = path;
		this.parser = parser;
		this.failureSink = failureSink;
	}

	public void open() throws IOException {
		reader = new FileReader(path);
		CSVFormat csvFormat = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
		this.csvParser = CSVParser.builder().setReader(reader).setFormat(csvFormat).get();
		open = true;
	}

	public Optional<T> next() {
		if (!open) {
			throw new IllegalStateException("IngestionSourceCSVImpl must be open before usage");
		}
		while (csvParser.iterator().hasNext()) {
			var record = csvParser.iterator().next();
			try {
				T parsed = parser.parse(record);
				return Optional.of(parsed);
			} catch (IllegalArgumentException e) {
				logToDLQ(e, record);
			}
		}
		return Optional.empty();
	}

	private void logToDLQ(IllegalArgumentException e, CSVRecord record) {
		if (failureSink != null) {
			var json = new JSONObject().put("error", e.getMessage())
				.put("timestamp", ZonedDateTime.now())
				.put("record_number", record.getRecordNumber())
				.put("line_number", csvParser.getCurrentLineNumber())
				.put("record", record.toString())
				.put("csv_file_path", path);
			failureSink.write(json.toString());
		}
	}

	@Override
	public void close() throws IOException {
		if (open) {
			reader.close();
			csvParser.close();
			open = false;
		}
	}

}
