package gpsjnm;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mrunit.mapreduce.ReduceDriver;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class GpsjnmTest {

    ReduceDriver<Text, PriceWritable, Text, Text> reduceDriver;

    @Before
    public void setUp() {
        GpsjnmReducer reducer = new GpsjnmReducer();
        reduceDriver = ReduceDriver.newReduceDriver(reducer);
    }

    @Test
    public void testReducer() throws IOException {
        String stationId = "test-station";

        List<PriceWritable> values = new ArrayList<>();
        values.add(new PriceWritable(1169.0, 49.2509, 11.22815));
        values.add(new PriceWritable(1179.0, 49.2509, 11.22815));
        values.add(new PriceWritable(1159.0, 49.2509, 11.22815));

        reduceDriver.withInput(new Text(stationId), values);

        List<org.apache.hadoop.mrunit.types.Pair<Text, Text>> outputs = reduceDriver.run();

        assert outputs.size() == 1 : "Expected 1 output, got " + outputs.size();

        String output = outputs.get(0).getFirst().toString();
        System.out.println("Output: " + output);

        // Akzeptiere sowohl Punkt als auch Komma
        String normalized = output.replace(',', '.');

        assert normalized.contains("49.25090") : "Latitude not correct: " + normalized;
        assert normalized.contains("11.22815") : "Longitude not correct: " + normalized;
        assert normalized.contains("1169.0000") : "Price not correct: " + normalized;
    }
}