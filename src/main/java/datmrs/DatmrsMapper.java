package datmrs;

import ncdc.RecordParser;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;
import ncdc.RecordParser;
public class DatmrsMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private Text stationDate = new Text();
    private final static IntWritable one = new IntWritable(1);
    private RecordParser parser = new RecordParser();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();
        parser.parse(line);

        if (parser.isValid()) {
            // Station ID (6-stellig) - z.B. "332130"
             String stationId = parser.getStation();
            //String stationId = parser.getFullStation().substring(0, 9);
            // Datum: Jahr + Monat + Tag (formatieren mit führenden Nullen)
            String year = String.format("%04d", parser.getYear());
            String month = String.format("%02d", parser.getMonth());
            String day = String.format("%02d", parser.getDay());

            // Composite Key: Station_Datum (z.B. "332130_19010101")
            String compositeKey = stationId + "_" + year + month + day;
            stationDate.set(compositeKey);

            // Jede Messung zählt als 1
            context.write(stationDate, one);
        }
    }
}