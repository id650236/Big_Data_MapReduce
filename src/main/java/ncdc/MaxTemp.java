package ncdc;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import name.JobName;

/**
 * Beispiel für primitiven M/R Job auf NCDC Daten.
 * 
 * Aufruf des M/R Jobs:
 * 
 * <pre>
 * yarn jar hadoop-0.0.1-SNAPSHOT.jar ncdc.MaxTemp /user/data/raw/ncdc/19xx/190* maxtemp
 * </pre>
 * 
 * Anzeige des Ergebnisses:
 * 
 * <pre>
 * hdfs dfs -cat /user/result/part-00000
 * </pre>
 * 
 * Ausgabe:
 * 
 * <pre>
 * year 1901	317
 * year 1902	244
 * year 1903	289
 * year 1904	256
 * year 1905	283
 * </pre>
 * 
 * Aufräumen vor Neustart
 * 
 * <pre>
 * hdfs dfs -rm -f /user/dbtWXX/result/* 
 * hdfs dfs -rmdir /user/dbtWXX/result
 * </pre>
 */

public class MaxTemp {

	public static class MaxTempMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

		private RecordParser parser = new RecordParser();
		
		@Override
		public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
			String line = value.toString();
			parser.parse(line);
			if (parser.isValid()) {
				if (parser.isAirTempQualified()) {
					context.write(new Text("year "+parser.getYear()), new IntWritable(parser.getAirtemp()));
				}
			}
		}
	}

	public static class MaxTempReducer extends Reducer<Text, IntWritable, Text, IntWritable> {

		@Override
		public void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
			int maxValue = Integer.MIN_VALUE;
			for (IntWritable value : values) {
				maxValue = Math.max(maxValue, value.get());
			}
			context.write(key, new IntWritable(maxValue));
		}
	}

	public static void main(String[] args) throws Exception {
		Job job = Job.getInstance(new Configuration(), JobName.getJobName("MAXTMP"));

		job.setOutputKeyClass(Text.class);
		job.setOutputValueClass(IntWritable.class);

		job.setMapperClass(MaxTempMapper.class);
		job.setCombinerClass(MaxTempReducer.class);
		job.setReducerClass(MaxTempReducer.class);

		job.setInputFormatClass(TextInputFormat.class);
		job.setOutputFormatClass(TextOutputFormat.class);

		FileInputFormat.setInputPaths(job, new Path(args[0]));
		FileOutputFormat.setOutputPath(job, new Path(args[1]));

		job.setJarByClass(MaxTemp.class);

		job.waitForCompletion(true);
	}

}
