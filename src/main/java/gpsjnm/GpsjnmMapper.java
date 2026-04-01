package gpsjnm;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public class GpsjnmMapper extends Mapper<LongWritable, Text, Text, PriceWritable> {

    // Cache für Tankstellen-Daten: UUID -> (lat, lon)
    private Map<String, GasStation> stations = new HashMap<>();
    private Text stationId = new Text();

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        // Distributed Cache laden
        String cacheFile = context.getLocalCacheFiles()[0].toString();

        try (BufferedReader reader = new BufferedReader(new FileReader(cacheFile))) {
            String line;
            while ((line = reader.readLine()) != null) {
                GasStation station = GasStation.parse(line);
                if (station != null) {
                    stations.put(station.getId(), station);
                }
            }
        }

        // Log: Wie viele Stationen geladen wurden
        System.out.println("Loaded " + stations.size() + " gas stations from cache");
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();
        String[] parts = line.split("\t");

        // changeprice.txt Format:
        // [0]?, [1]UUID, [2]?, [3]?, [4]Diesel, [5]Datum, [6]?
        if (parts.length >= 5) {
            String uuid = parts[1];           // Spalte 2: Tankstellen-ID
            double price;

            try {
                price = Double.parseDouble(parts[4]);  // Spalte 5: Dieselpreis
            } catch (NumberFormatException e) {
                return; // Ungültiger Preis → ignorieren
            }

            GasStation station = stations.get(uuid);
            if (station != null) {
                // Emit: (stationId, (price, lat, lon))
                stationId.set(uuid);
                context.write(stationId, new PriceWritable(price, station.getLat(), station.getLon()));
            }
            // Wenn Station nicht in cache: ignorieren (kein Join-Partner)
        }
    }
}
