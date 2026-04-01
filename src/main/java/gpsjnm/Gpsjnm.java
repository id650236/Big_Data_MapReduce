package gpsjnm;

import name.JobName;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class Gpsjnm extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: Gpsjnm <gasstations.txt> <changeprice.txt> <output>");
            return -1;
        }

        Configuration conf = getConf();

        // Job-Name automatisch aus Klassennamen "Gpsjnm" → "GPSJNM"
        Job job = Job.getInstance(conf, JobName.getJobName(getClass().getSimpleName()));

        job.setJarByClass(Gpsjnm.class);

        // Distributed Cache: gasstations.txt in allen Mappern verfügbar
        job.addCacheFile(new Path(args[0]).toUri());

        job.setMapperClass(GpsjnmMapper.class);
        job.setReducerClass(GpsjnmReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(PriceWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[1]));
        FileOutputFormat.setOutputPath(job, new Path(args[2]));

        // Für schnelleres Debuggen
        job.setMaxMapAttempts(1);
        job.setMaxReduceAttempts(1);

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Gpsjnm(), args);
        System.exit(exitCode);
    }
}
