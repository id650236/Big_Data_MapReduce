package wordcnt;

import java.io.IOException;
import java.util.StringTokenizer;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class PalindromeMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private final static IntWritable one = new IntWritable(1);
    private Text word = new Text();

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().toLowerCase();

        // Alle Nicht-Buchstaben durch Leerzeichen ersetzen
        StringBuilder cleaned = new StringBuilder();
        for (char c : line.toCharArray()) {
            if (Character.isLetter(c)) {
                cleaned.append(c);
            } else {
                cleaned.append(' ');
            }
        }

        // Tokenisierung
        StringTokenizer tokenizer = new StringTokenizer(cleaned.toString());
        while (tokenizer.hasMoreTokens()) {
            String token = tokenizer.nextToken();

            // Nur Wörter mit mindestens 3 Buchstaben
            if (token.length() >= 3) {
                word.set(token);
                context.write(word, one);
            }
        }
    }
}