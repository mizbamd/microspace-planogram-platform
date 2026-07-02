package io.reference.microspace.flink;

import io.reference.microspace.domain.SpaceChangeEvent;
import io.reference.microspace.pipeline.PlanogramTransforms;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.HashMap;
import java.util.Map;

/**
 * Bounded stream job: reads CSV space-change file, appends TWCS history in Cassandra.
 */
public class SpaceChangeStreamJob {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        String inputPath = params.get("input", "data/samples/space_changes_2026-06.csv");
        String cassandraHost = params.get("cassandra-host", "localhost");
        int cassandraPort = params.getInt("cassandra-port", 9042);

        FileSource<String> source = FileSource.forRecordStreamFormat(new TextLineInputFormat(), new Path(inputPath)).build();

        DataStream<SpaceChangeEvent> changes = env.fromSource(source, org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(), "space-change-file")
                .filter(line -> !line.startsWith("club_nbr"))
                .map(new CsvToChange())
                .name("parse-change-events");

        changes.addSink(new ChangeSink(cassandraHost, cassandraPort)).name("cassandra-history");

        env.execute("space-change-stream");
    }

    static class CsvToChange implements MapFunction<String, SpaceChangeEvent> {
        @Override
        public SpaceChangeEvent map(String line) {
            String[] parts = line.split(",", -1);
            Map<String, String> row = new HashMap<>();
            String[] headers = {"club_nbr", "item_nbr", "fixture_id", "planogram_id", "change_type", "shelf_position", "facings", "changed_at"};
            for (int i = 0; i < headers.length; i++) {
                row.put(headers[i], parts[i]);
            }
            return PlanogramTransforms.fromChangeRow(row);
        }
    }

    static class ChangeSink implements org.apache.flink.streaming.api.functions.sink.SinkFunction<SpaceChangeEvent> {
        private final String host;
        private final int port;

        ChangeSink(String host, int port) {
            this.host = host;
            this.port = port;
        }

        @Override
        public void invoke(SpaceChangeEvent value, Context context) {
            CassandraWriter.writeChange(host, port, value);
        }
    }
}
