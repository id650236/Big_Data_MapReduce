package wordcnt;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class PalindromeReducer extends Reducer<Text, IntWritable, Text, Text> {


    private static final int MAX_WORDS = 100000;
    private Map<String, Integer> wordCounts = new HashMap<>();

    @Override
    public void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {

        int sum = 0;
        for (IntWritable val : values) {
            sum += val.get();
        }

        // Speichere die Summe für dieses Wort
        wordCounts.put(key.toString(), sum);

        // Bei zu vielen Wörtern zwischenspeichern und Map leeren
        if (wordCounts.size() > MAX_WORDS) {
            flushPartialResults(context);
        }
    }

    private void flushPartialResults(Context context)
            throws IOException, InterruptedException {

        for (Map.Entry<String, Integer> entry : wordCounts.entrySet()) {
            String word = entry.getKey();
            int count = entry.getValue();

            // Rückwärts geschriebenes Wort
            String reversed = new StringBuilder(word).reverse().toString();

            // Selbst-Palindrom (wie "level")
            if (word.equals(reversed)) {
                context.write(new Text(word), new Text(count + ":" + count));
            }
            // Normales Palindrom-Paar (beide existieren)
            else if (wordCounts.containsKey(reversed)) {
                int reversedCount = wordCounts.get(reversed);

                if (word.compareTo(reversed) < 0) {
                    if (count >= reversedCount) {
                        context.write(new Text(word), new Text(count + ":" + reversedCount));
                    } else {
                        context.write(new Text(reversed), new Text(reversedCount + ":" + count));
                    }
                }
            }
            else {
                context.write(new Text(word), new Text(count + ":0"));
            }
        }
        wordCounts.clear();
    }

    @Override
    protected void cleanup(Context context)
            throws IOException, InterruptedException {
        // Restliche Ergebnisse ausgeben
        flushPartialResults(context);
    }
}