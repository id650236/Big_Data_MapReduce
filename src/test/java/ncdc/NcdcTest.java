package ncdc;

import datmrs.DatmrsMapper;
import datmrs.DatmrsReducer;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mrunit.mapreduce.MapDriver;
import org.apache.hadoop.mrunit.mapreduce.ReduceDriver;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class NcdcTest {

    MapDriver<LongWritable, Text, Text, IntWritable> mapDriver;
    ReduceDriver<Text, IntWritable, Text, Text> reduceDriver;

    @Before
    public void setUp() {
        DatmrsMapper mapper = new DatmrsMapper();
        mapDriver = MapDriver.newMapDriver(mapper);

        DatmrsReducer reducer = new DatmrsReducer();
        reduceDriver = ReduceDriver.newReduceDriver(reducer);
    }

    @Test
    public void testMapper() throws IOException {
        // Vollständige NCDC-Zeile
        String ncdcLine = "0029029070999991901010106004+64333+023450FM-12+000599999V0202701N015919999999N0000001N9-00781" +
                          "99999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999";

        mapDriver.withInput(new LongWritable(1), new Text(ncdcLine));

        mapDriver.withOutput(new Text("029070_19010101"), new IntWritable(1));

        mapDriver.runTest();
    }

    @Test
    public void testReducer() throws IOException {
        // Verwende die gleiche Station-ID wie im Mapper
        String stationId = "029070";

        // Tag 1: 6 Messungen
        Text key1 = new Text(stationId + "_19010101");
        List<IntWritable> values1 = new ArrayList<>();
        for (int i = 0; i < 6; i++) values1.add(new IntWritable(1));
        reduceDriver.withInput(key1, values1);

        // Tag 2: 24 Messungen
        Text key2 = new Text(stationId + "_19010102");
        List<IntWritable> values2 = new ArrayList<>();
        for (int i = 0; i < 24; i++) values2.add(new IntWritable(1));
        reduceDriver.withInput(key2, values2);

        // Tag 3: 48 Messungen
        Text key3 = new Text(stationId + "_19010103");
        List<IntWritable> values3 = new ArrayList<>();
        for (int i = 0; i < 48; i++) values3.add(new IntWritable(1));
        reduceDriver.withInput(key3, values3);

        List<org.apache.hadoop.mrunit.types.Pair<Text, Text>> outputs = reduceDriver.run();

        boolean foundStation = false;
        for (org.apache.hadoop.mrunit.types.Pair<Text, Text> output : outputs) {
            String key = output.getFirst().toString();
            String value = output.getSecond().toString();

            System.out.println("Output: " + key + " -> " + value);

            if (key.equals(stationId)) {
                String[] parts = value.split("\t");
                assert parts[0].equals("0");
                assert parts[1].equals("1");
                assert parts[2].equals("1");
                assert parts[3].equals("0");
                assert parts[4].equals("1");
                assert parts[5].equals("0");
                foundStation = true;
            }
        }

        assert foundStation : "Station " + stationId + " nicht gefunden";
    }

    @Test
    public void testRegionAggregation() throws IOException {
        // Zwei Stationen in Region 0
        Text key1 = new Text("012345_19010101");
        List<IntWritable> values1 = new ArrayList<>();
        for (int i = 0; i < 24; i++) values1.add(new IntWritable(1));
        reduceDriver.withInput(key1, values1);

        Text key2 = new Text("023456_19010101");
        List<IntWritable> values2 = new ArrayList<>();
        for (int i = 0; i < 24; i++) values2.add(new IntWritable(1));
        reduceDriver.withInput(key2, values2);

        List<org.apache.hadoop.mrunit.types.Pair<Text, Text>> outputs = reduceDriver.run();

        boolean foundRegion = false;
        for (org.apache.hadoop.mrunit.types.Pair<Text, Text> output : outputs) {
            String key = output.getFirst().toString();
            String value = output.getSecond().toString();

            if (key.equals("R_0")) {
                String[] parts = value.split("\t");
                // 2 Tage mit 24 Messungen → T24 = 2
                assert parts[2].equals("2");
                foundRegion = true;
            }
        }

        assert foundRegion : "Region nicht in Ausgabe gefunden";
    }
}