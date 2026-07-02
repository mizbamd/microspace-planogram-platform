package io.reference.microspace.flink;

import io.reference.microspace.domain.FixturePlacement;
import io.reference.microspace.pipeline.PlanogramTransforms;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Batch job: reads validated planogram CSV and materializes Cassandra serving tables.
 */
public class FixturePlacementBatchJob {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        String inputPath = params.get("input", "data/samples/planogram_2026-06-01.csv");
        String cassandraHost = params.get("cassandra-host", "localhost");
        int cassandraPort = params.getInt("cassandra-port", 9042);

        FileSource<String> source = FileSource.forRecordStreamFormat(new TextLineInputFormat(), new Path(inputPath)).build();

        DataStream<FixturePlacement> placements = env
                .fromSource(source, org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(), "planogram-csv")
                .filter(line -> !line.startsWith("club_nbr"))
                .map(new CsvToPlacement())
                .name("normalize-placements");

        placements.addSink(new FixturePlacementBatchJob.CassandraPlacementSink(cassandraHost, cassandraPort))
                .name("cassandra-serving");

        env.execute("fixture-placement-batch");
    }

    static class CsvToPlacement implements MapFunction<String, FixturePlacement> {
        @Override
        public FixturePlacement map(String line) {
            String[] parts = line.split(",", -1);
            String[] headers = {"club_nbr", "planogram_id", "fixture_id", "item_nbr", "shelf_position", "facings", "segment", "effective_date"};
            Map<String, String> row = new HashMap<>();
            for (int i = 0; i < headers.length; i++) {
                row.put(headers[i], parts[i]);
            }
            FixturePlacement placement = PlanogramTransforms.fromStagingRow(row);
            return new FixturePlacement(
                    placement.clubNbr(),
                    placement.planogramId(),
                    placement.fixtureId(),
                    placement.itemNbr(),
                    placement.shelfPosition(),
                    placement.facings(),
                    placement.segment(),
                    placement.effectiveDate(),
                    Instant.now());
        }
    }

    static class CassandraPlacementSink implements org.apache.flink.streaming.api.functions.sink.SinkFunction<FixturePlacement> {
        private final String host;
        private final int port;

        CassandraPlacementSink(String host, int port) {
            this.host = host;
            this.port = port;
        }

        @Override
        public void invoke(FixturePlacement value, Context context) {
            CassandraWriter.writePlacement(host, port, value);
        }
    }
}
