package secsort;

import java.io.IOException;
import java.util.Random;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import types.IntPairFullComparator;
import types.IntPairPrefixComparator;
import types.IntPairPrefixPartitioner;
import types.IntPairWritable;

/**
 * secondary sort
 *
 * Goal:
 * 
 * data has type (a,b,c). c-values shall be processed for each a, ordered by b
 * (or: ordered by (a,b)). We may define (a,b) as shuffle-key, but the same
 * reducer should handle all c-values (rather than distributing different (a,*)
 * pairs to different reducers).
 * 
 * Solution:
 * 
 * Use (a,b) as shuffle-key, but partitioner considers only the a-component.
 * This would, however, yield a single((a,b),{c...}) pair (as (a,1) equals
 * (a,2)), but does not sort the c-values. If we want to achieve (in a single
 * reduce-call) (a,{(b,c)...}), ordered by b-values, we need to re-group: not
 * the full key must match, but only part of the key, in order to go into the
 * same group. This is achieved by defining a grouping comparator.
 * 
 * Much better than collecting all data internally in the reducer and sort it
 * there (memory!).
 * 
 * Demo generates random data per input line, feed with any file. b-values are
 * "encoded" in c-values to observe a successful ordering. Ordered by a,
 * b-values are ignored at reducer, c-values ordered by b.
 * 
 * <pre>
 * [0,9]	2.1 7.1 2.2 2.3 8.3 5.4 3.6 4.7 9.8 9.9 
 * [1,6]	4.0 7.1 4.2 0.5 6.6 7.6 2.6 
 * [2,9]	7.0 2.0 7.1 1.2 1.3 5.4 4.9 1.9 
 * [3,9]	1.1 9.2 1.3 2.3 9.4 7.4 6.5 1.7 9.7 7.8 8.8 4.8 5.9 
 * [4,9]	0.0 4.0 2.1 9.2 1.2 9.4 3.6 4.9 5.9 0.9 
 * [5,9]	2.0 7.0 3.1 9.1 8.1 6.2 7.2 7.3 9.4 3.4 5.5 2.5 5.5 9.9 
 * [6,6]	5.0 0.0 6.0 8.1 8.3 0.4 4.5 9.6 
 * [7,9]	0.0 0.1 2.2 7.2 7.3 5.4 5.4 4.6 9.8 6.9 1.9 
 * [8,9]	3.1 3.1 4.3 8.5 5.6 0.6 6.6 7.9 
 * [9,7]	1.1 4.1 6.2 9.3 6.3 2.4 0.4 9.5 0.7 3.7 8.7
 * </pre>
 * 
 */

public class SecondarySort {

	public static void main(String[] args) throws Exception {
		Configuration conf = new Configuration();
		Job job = Job.getInstance(conf, SecondarySort.class.getSimpleName());

		job.setJarByClass(SecondarySort.class);

		job.setPartitionerClass(IntPairPrefixPartitioner.class);
		job.setGroupingComparatorClass(IntPairPrefixComparator.class);
		// not necessary, as compareTo of IntWritable does the same
		job.setSortComparatorClass(IntPairFullComparator.class);

		job.setMapOutputKeyClass(IntPairWritable.class);
		job.setMapOutputValueClass(DoubleWritable.class);

		job.setOutputKeyClass(Text.class);
		job.setOutputValueClass(Text.class);

		job.setInputFormatClass(TextInputFormat.class);
		job.setOutputFormatClass(TextOutputFormat.class);

		job.setMapperClass(MyMapper.class);
		job.setReducerClass(MyReducer.class);

		FileInputFormat.setInputPaths(job, new Path(args[0]));
		FileOutputFormat.setOutputPath(job, new Path(args[1]));

		job.waitForCompletion(true);
	}

	public static class MyMapper extends Mapper<LongWritable, Text, IntPairWritable, DoubleWritable> {
		private Random r = new Random();

		@Override
		public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
			int x = r.nextInt(10), y = r.nextInt(10);
			context.write(new IntPairWritable(x, y), new DoubleWritable(r.nextInt(10) + 0.1 * y));
		}
	}

	public static class MyReducer extends Reducer<IntPairWritable, DoubleWritable, Text, Text> {
		@Override
		public void reduce(IntPairWritable key, Iterable<DoubleWritable> values, Context context)
				throws IOException, InterruptedException {
			String s = "";
			for (DoubleWritable w : values)
				s += w.toString() + " ";
			context.write(new Text(key.toString()), new Text(s));
		}
	}

}
