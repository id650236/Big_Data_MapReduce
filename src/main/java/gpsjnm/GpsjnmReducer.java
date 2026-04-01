package gpsjnm;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;

public class GpsjnmReducer extends Reducer<Text, PriceWritable, Text, Text> {

    @Override
    protected void reduce(Text key, Iterable<PriceWritable> values, Context context)
            throws IOException, InterruptedException {

        double sum = 0;
        int count = 0;
        double lat = 0;
        double lon = 0;

        for (PriceWritable priceWritable : values) {
            sum += priceWritable.getPrice();
            count++;
            lat = priceWritable.getLat();
            lon = priceWritable.getLon();
        }

        if (count > 0) {
            double avgPrice = sum / count;
            String output = String.format("%.5f %.5f %.4f", lat, lon, avgPrice);

            // Value darf nicht null sein!
            context.write(new Text(output), new Text(""));
        }
    }
}