package datmrs;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public class DatmrsReducer extends Reducer<Text, IntWritable, Text, Text> {

    // Für Station-Aggregation
    private Map<String, StationStatsWritable> stationStats = new HashMap<>();

    // Für Region-Aggregation
    private Map<String, StationStatsWritable> regionStats = new HashMap<>();

    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {

        // key = "Station_Datum
        String compositeKey = key.toString();
        String[] parts = compositeKey.split("_");

        // Station ID (erster Teil)
        String stationId = parts[0];

        // Region = erstes Zeichen der Station
        String region = stationId.substring(0, 1);

        // Summe der Messungen für diesen Tag
        int countPerDay = 0;
        for (IntWritable val : values) {
            countPerDay += val.get();
        }

        // Station-Statistik aktualisieren
        StationStatsWritable stationStat = stationStats.getOrDefault(stationId, new StationStatsWritable());
        stationStat.addCount(countPerDay);
        stationStats.put(stationId, stationStat);

        // Region-Statistik aktualisieren
        StationStatsWritable regionStat = regionStats.getOrDefault(region, new StationStatsWritable());
        regionStat.addCount(countPerDay);
        regionStats.put(region, regionStat);
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // 1. Station-Statistiken ausgeben
        for (Map.Entry<String, StationStatsWritable> entry : stationStats.entrySet()) {
            String stationId = entry.getKey();
            String output = entry.getValue().toOutputString();
            context.write(new Text(stationId), new Text(output));
        }

        // 2. Region-Statistiken ausgeben (R_" als Präfix)
        for (Map.Entry<String, StationStatsWritable> entry : regionStats.entrySet()) {
            String region = entry.getKey();
            String output = entry.getValue().toOutputString();
            context.write(new Text("R_" + region), new Text(output));
        }
    }
}