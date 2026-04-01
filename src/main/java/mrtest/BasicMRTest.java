package mrtest;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.junit.Test;

import name.JobName;

/** 
 * Quelle: https://github.com/bobfreitas/minicluster-mr2/ 
 *
 * 
 * [[WINDOWS-NUTZER]]
 * 
 * Es muss winutils.exe und eine hadoop.dll installiert werden. Wie hier 
 * beschrieben: https://cwiki.apache.org/confluence/display/HADOOP2/WindowsProblems
 * Anschließend ggf jeweils ein "/" zu Beginn der Pfade IN_DIR und DATA_DIR hinzufügen.
 * 
 */

public class BasicMRTest extends MRTestBase {

    private static String IN_DIR = "testing/wordcount/input";
    private static String OUT_DIR = "testing/wordcount/output";
    private static String DATA_FILE = "sample.txt";

    @Test
    public void testClusterWithData() throws Throwable {
        Path inDir = new Path(IN_DIR);
        Path outDir = new Path(OUT_DIR);
        
        // make sure we can write these files
        fs.delete(inDir, true);
        fs.delete(outDir,true);
        
        // create the input data files
        List<String> content = new ArrayList<String>();
        content.add("She sells seashells at the seashore, and she sells nuts in the mountain.");
        writeHDFSContent(fs, inDir, DATA_FILE, content);
        
        // set up the job, submit the job and wait for it complete
        Job job = Job.getInstance(conf, JobName.getJobName("TEST") );
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        job.setMapperClass(BasicWordCount.TokenizerMapper.class);
        job.setReducerClass(BasicWordCount.IntSumReducer.class);
        FileInputFormat.addInputPath(job, inDir);
        FileOutputFormat.setOutputPath(job, outDir);
        job.waitForCompletion(true);
        assertTrue(job.isSuccessful());
        
        // now check that the output is as expected
        List<String> results = getJobResults(fs, outDir);
        assertTrue(results.contains("She\t1"));
        assertTrue(results.contains("sells\t2"));
        assertEquals(12,results.size());
        
        // clean up after test case
        fs.delete(inDir, true);
        fs.delete(outDir,true);
        
    }
    
}

