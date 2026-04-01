package wordcnt;

import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.List;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mrunit.mapreduce.MapDriver;
import org.apache.hadoop.mrunit.mapreduce.MapReduceDriver;
import org.apache.hadoop.mrunit.mapreduce.ReduceDriver;
import org.apache.hadoop.mrunit.types.Pair;
import org.junit.Before;
import org.junit.Test;

public class PalindromeTest {

    MapDriver<LongWritable, Text, Text, IntWritable> mapDriver;
    ReduceDriver<Text, IntWritable, Text, Text> reduceDriver;
    MapReduceDriver<LongWritable, Text, Text, IntWritable, Text, Text> mapReduceDriver;

    @Before
    public void setUp() {
        PalindromeMapper mapper = new PalindromeMapper();
        mapDriver = MapDriver.newMapDriver(mapper);

        PalindromeReducer reducer = new PalindromeReducer();
        reduceDriver = ReduceDriver.newReduceDriver(reducer);

        mapReduceDriver = MapReduceDriver.newMapReduceDriver(mapper, reducer);
    }

    @Test
    public void testMapper() throws IOException {
        mapDriver.withInput(new LongWritable(1), new Text("Hello world test"));
        mapDriver.withOutput(new Text("hello"), new IntWritable(1));
        mapDriver.withOutput(new Text("world"), new IntWritable(1));
        mapDriver.withOutput(new Text("test"), new IntWritable(1));
        mapDriver.runTest();
    }

    @Test
    public void testMapperWithPunctuation() throws IOException {
        mapDriver.withInput(new LongWritable(1), new Text("Hello, world! Test..."));
        mapDriver.withOutput(new Text("hello"), new IntWritable(1));
        mapDriver.withOutput(new Text("world"), new IntWritable(1));
        mapDriver.withOutput(new Text("test"), new IntWritable(1));
        mapDriver.runTest();
    }

    @Test
    public void testMapperWithShortWords() throws IOException {
        mapDriver.withInput(new LongWritable(1), new Text("a an the cat"));
        mapDriver.withOutput(new Text("the"), new IntWritable(1));
        mapDriver.withOutput(new Text("cat"), new IntWritable(1));
        mapDriver.runTest();
    }

    @Test
    public void testPalindromeDetection() throws IOException {
        String input = "seil seil seil lies lies lies lies way way way way way way";

        mapReduceDriver.withInput(new LongWritable(1), new Text(input));

        List<Pair<Text, Text>> outputs = mapReduceDriver.run();

        boolean foundLies = false;
        boolean foundWay = false;

        for (Pair<Text, Text> output : outputs) {
            String key = output.getFirst().toString();
            String value = output.getSecond().toString();

            System.out.println("Output: " + key + " -> " + value);

            if (key.equals("lies") && value.equals("4:3")) {
                foundLies = true;
            }
            if (key.equals("way") && value.equals("6:0")) {
                foundWay = true;
            }
        }

        assertTrue("Palindrom 'lies:seil' nicht korrekt erkannt", foundLies);
        assertTrue("Palindrom 'way:yaw' nicht korrekt erkannt", foundWay);
    }

    @Test
    public void testSelfPalindrome() throws IOException {
        String input = "level level level level";

        mapReduceDriver.withInput(new LongWritable(1), new Text(input));

        boolean foundLevel = false;

        for (Pair<Text, Text> output : mapReduceDriver.run()) {
            String key = output.getFirst().toString();
            String value = output.getSecond().toString();

            if (key.equals("level") && value.equals("4:4")) {
                foundLevel = true;
            }
        }

        assertTrue("Selbst-Palindrom 'level' nicht korrekt erkannt", foundLevel);
    }
}