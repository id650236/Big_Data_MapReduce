package compare;

import java.io.IOException;
import java.util.LinkedList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.log4j.Logger;

/**
 * generic comparison of results
 * 
 * Usage: yarn jar hadoop-0.0.1-SNAPSHOT.jar compare.Compare FILE1 FILE2 RESULT
 * 
 * We assume that only one VALUE is associated with each KEY, so the two VALUES
 * of corresponding KEYS (in both files) are compared. Summary is provided in
 * RESULT. The fields in the file are assumed to be separated by COMPARE_SEP.
 * The first COMPARE_KEYLENGTH fields are assumed to build the key, the last one
 * is assumed to be the value (ignoring any further columns). It is assumed that
 * the key occurs only once per input file, such that inputs from both files
 * are easily associated to each other by their key. Value comparison is done on
 * string level first and (if that does not lead to equality) the value is
 * parsed as a double value and compared again.
 *
 * @author hoeppnef
 */

public class Compare {

	static final String COMPARE_SEP = "compare.separator";
	static final String COMPARE_KEYLENGTH = "compare.keylength";

	public static void main(String[] args) throws Exception {
		Configuration conf = new Configuration();
		
		// works for MATMUL, CRKHSH
		conf.setInt(COMPARE_KEYLENGTH, 2);
		conf.set(COMPARE_SEP, "\t");
		
		Job job = Job.getInstance(conf, Compare.class.getSimpleName());
		job.setJarByClass(Compare.class);

		job.setMapOutputKeyClass(Text.class);
		job.setMapOutputValueClass(Text.class);

		job.setOutputKeyClass(Text.class);
		job.setOutputValueClass(Text.class);

		job.setInputFormatClass(TextInputFormat.class);
		job.setOutputFormatClass(TextOutputFormat.class);

		MultipleInputs.addInputPath(job, new Path(args[0]), TextInputFormat.class, CmpM.class);
		MultipleInputs.addInputPath(job, new Path(args[1]), TextInputFormat.class, CmpM.class);
		FileOutputFormat.setOutputPath(job, new Path(args[2]));
		job.setReducerClass(CmpR.class);
		job.setNumReduceTasks(1); 

		FileSystem.get(conf).delete(new Path(args[2]), true);

		job.waitForCompletion(true);
	}

	public static class CmpM extends Mapper<LongWritable, Text, Text, Text> {
		private String sep;
		private int keylen;
		private Text outkey,outval;
		
		@Override
		public void setup(Context context) {
			Configuration c = context.getConfiguration();
			sep = c.get(COMPARE_SEP);
			keylen = c.getInt(COMPARE_KEYLENGTH, 1);
			outkey = new Text();
			outval = new Text();
		}

		@Override
		public void map(LongWritable key,Text value,Context context) throws IOException, InterruptedException {
			String[] components = value.toString().split(sep);
			String k=components[0], v=components[components.length-1];
			for (int i=1;i<components.length-1;++i) 
				if (i<keylen) k=k+sep+components[i]; else v=components[i]+sep+v;
			if (k.matches("[0-9]*")) k = Integer.toString(Integer.parseInt(k)); // drop leading 0 
			outkey.set(k); outval.set(v);
			context.write(outkey, outval);
		}
	}
	
	public static class CmpR extends Reducer<Text, Text, Text, Text> {
		private List<String> noValues = new LinkedList<String>();
		private List<String> onlyOneKey = new LinkedList<String>();
		private List<String> moreThanTwoKeys = new LinkedList<String>();
		private long matches = 0, total = 0;
		private Logger log = Logger.getLogger(CmpR.class);
		
		@Override
		public void reduce(Text key,Iterable<Text> iter,Context context) throws IOException, InterruptedException {
			String first = null, second = null;
			int count = 0;
			for (Text t : iter) {
				++count;
				if (first==null) first=t.toString(); else if (second==null) second=t.toString();
				//log.info("CMPR "+count+" "+key+" "+t);
			}
			switch (count) {
			case 0:
				if (noValues.size()<1000) noValues.add(key.toString());
				break;
			case 1:
				if (onlyOneKey.size()<1000) onlyOneKey.add(key.toString());
				break;
			case 2:
				if (isSame(first, second))
					++matches;
				else
					context.write(key, new Text(first + "/" + second));
				break;
			default:
				if (moreThanTwoKeys.size()<1000) moreThanTwoKeys.add(key.toString());
				break;
			}
			++total;
		}
		
		@Override
		public void cleanup(Context context) throws IOException, InterruptedException {
			context.write(new Text("#NOVALUES"), new Text(noValues.toString()));
			context.write(new Text("#ONLYONEKEY"), new Text(onlyOneKey.toString()));
			context.write(new Text("#MORETHANTWOKEYS"), new Text(moreThanTwoKeys.toString()));
			context.write(new Text("#MATCHES"), new Text(matches+" out of "+total));
		}

		public boolean isSame(String a,String b) {
			if (a.equals(b)) return true;
			try {
				if (Math.abs(Double.parseDouble(a)-Double.parseDouble(b))<1E-6) return true;
			} catch (NumberFormatException e) { /*nothing*/ }
			return false;
		}
	}

}
