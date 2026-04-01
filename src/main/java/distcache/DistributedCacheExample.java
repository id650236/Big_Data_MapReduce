package distcache;

import name.JobName;
import org.apache.commons.io.FilenameUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.compress.DefaultCodec;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;

public class DistributedCacheExample extends Configured implements Tool {
	
    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new DistributedCacheExample(), args));
    }

    @Override
    public int run(String[] args) throws Exception {
        // Wenn wir ins HDFS schreiben oder von da lesen wollen, muss der Pfad absolut 
    	// sein. Sonst wird lokal gelesen. alternativ auch: io.IoHelper.getHdfsHome
        Configuration conf = getConf();
        FileSystem.get(conf); // Stellt sicher, das dfs.user.home.dir.prefix gesetzt ist. der spätere Aufruf path.getFileSystem(conf), tut dies auch, aber zu spät.
        final String fileSystem = conf.get("fs.defaultFS"); // Lokal ist das local:///, auf dem Cluster hdfs://lovelace.ielc:8020
        final String userHomes = conf.get("dfs.user.home.dir.prefix");
        final String username = System.getProperty("user.name");
        final Path hdfsHome = new Path(fileSystem + userHomes + "/" + username);

        final Path path = new Path(hdfsHome, "distcache/myFile.seq"); // Pfade konkatenieren

        // Schreiben eines Sequencefiles. Da der Pfad ins HDFS verweist, wird auch direkt dorthin geschrieben
        try (final SequenceFile.Writer writer = SequenceFile.createWriter(conf,
                SequenceFile.Writer.file(path),
                SequenceFile.Writer.keyClass(IntWritable.class),
                SequenceFile.Writer.valueClass(Text.class),
                SequenceFile.Writer.bufferSize(8192),
                SequenceFile.Writer.compression(SequenceFile.CompressionType.BLOCK, new DefaultCodec()))) {
            final IntWritable key = new IntWritable();
            final Text value = new Text();
            for (int i = 0; i < 3; i++) {
                key.set(i);
                value.set(Integer.toString(i));
                writer.append(key, value);
            }
        }

        final FileSystem fs = path.getFileSystem(conf);
        if (!fs.exists(path)) { // Überprüfen, ob die datei existiert. (Tut sie, weil sie gerade erstellt wurde)
            try (final FSDataOutputStream out = fs.create(path, false, 8192); // nicht überschreiben und einen Puffer mit 8192 bytes verwenden
                 final PrintWriter outWriter = new PrintWriter(new OutputStreamWriter(out))) {
                outWriter.println("Hello");
                outWriter.println("World");
            }
        }

        // Datei wird über den distributed cache an mapper und reducer verteilt. Der job selber ist nur ein Beispiel.
        final Job job = Job.getInstance(conf, JobName.getJobName(getClass().getSimpleName()));
        FileInputFormat.addInputPath(job, new Path("/user/data/raw/dnas/chr1.fna"));
        FileInputFormat.addInputPath(job, new Path("/user/data/raw/dnas/chr2.fna"));
        FileInputFormat.addInputPath(job, new Path("/user/data/raw/dnas/chr3.fna"));
        FileInputFormat.addInputPath(job, new Path("/user/data/raw/dnas/chr4.fna"));
        FileInputFormat.addInputPath(job, new Path("/user/data/raw/dnas/chr5.fna"));
        job.setInputFormatClass(TextInputFormat.class);

        job.setJarByClass(getClass());
        job.setMaxMapAttempts(1);
        job.setNumReduceTasks(0); // keine Reducer. Funktioniert wie im Mapper

        // Datei zu distributed Cache hinzufügen
        job.addCacheFile(path.toUri());
        job.setMapperClass(MyMapper.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileOutputFormat.setOutputPath(job, new Path("distcache/output"));

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static class MyMapper extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            final URI[] cacheFiles = context.getCacheFiles();
            assert cacheFiles != null;
            final IntWritable key = new IntWritable();
            final Text value = new Text();
            final String hostName = InetAddress.getLocalHost().getHostName();

            for (URI cacheFile : cacheFiles) {
                // cacheFile ist die originale URI (hdfs://...)
                // Die Datei wurde automatisch ins lokale Dateisystem in das aktuelle Arbeitsverzeichnis kopiert.
                // Wir brauchen also den Dateinamen
                String name = FilenameUtils.getName(cacheFile.toString());
                //
                final Text outKey = new Text(hostName);
                final java.nio.file.Path path = Paths.get(name);
                final BasicFileAttributes attributes = Files.readAttributes(path, BasicFileAttributes.class);
                outKey.set(hostName + " : " + path.toAbsolutePath() + " : " + attributes.fileKey());
                try (final SequenceFile.Reader reader = new SequenceFile.Reader(context.getConfiguration(),
                        SequenceFile.Reader.file(new Path(path.toUri())),
                        // java.nio.file.Path kennt HDFS nicht und generiert eine file:// für die lokale Datei.
                        // org.apache.hadoop.fs.Path verwendet für relative Pfade das Standarddateisystem.
                        // Innerhalb des Clusters ist das das HDFS. Auf ihrem Rechner oder auf turing.ielc wäre es aber das lokale Dateisystem.
                        SequenceFile.Reader.bufferSize(8192))) {
                    while (reader.next(key, value)) {
                        context.write(outKey, value);
                        // Im key steht der Hostname, der Dateipfad und eine genaue Bezeichnung der Datei (Device und Inode).
                        // Wenn zwei Mapper auf derselben Maschine ausgeführt wurden, ist zu sehen, dass der Pfad
                        // unterschiedlich ist, aber Device und Inode gleich sind. Die Datei gibt es also genau ein mal
                        // im lokalen Dateisystem.
                        // Bei verschiedenen Maschinen ist es auch eine lokale Datei.
                    }
                }
            }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        }
    }
}
