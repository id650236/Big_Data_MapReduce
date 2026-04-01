package datmrs;

import name.JobName;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class Datmrs extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
             System.err.println("Usage: Datmrs <input path> <output path>");
            return -1;
        }

        Configuration conf = getConf();

        // job Name
        Job job = Job.getInstance(conf, JobName.getJobName(getClass().getSimpleName()));

        job.setJarByClass(Datmrs.class);

        // Mapper, Combiner, Reducer setzen
        job.setMapperClass(DatmrsMapper.class);
        job.setCombinerClass(DatmrsCombiner.class);  // für Optimierung
        job.setReducerClass(DatmrsReducer.class);

        // Ausgabe-Typen
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Mapper-Ausgabe-Typen
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);

        // Ein- und Ausgabe-Pfade
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        // Für schnelleres Debuggen
        job.setMaxMapAttempts(1);
        job.setMaxReduceAttempts(1);

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Datmrs(), args);
        System.exit(exitCode);
    }
}