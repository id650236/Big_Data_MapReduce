package mapfile;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.io.MapFile;
import org.apache.hadoop.io.Text;

/**
 * driver program
 * 
 * yields output "berta"
 * 
 * produces two files:
 * 
 * <pre>
 * maptest/data
 * a	anna
 * b	berta
 * c	charlie
 * d	doris
 * 
 * maptest/index
 * a	121
 * b	144
 * c	168
 * d	194
 * </pre>
 * 
 * Reader could be used in a MR-Mapper to lookup some values (initialize in
 * setup(), query in map(), close in cleanup())
 */

public class MapFileDemo {

	static final String[][] DATA = { { "a", "anna" }, { "b", "berta" }, { "c", "charlie" }, { "d", "doris" } };

	public static void main(String[] args) throws IOException {
		build(args[0]);
		System.out.println(access(args[0], "b"));
	}

	public static void build(String mapfilename) throws IOException {

		Configuration conf = new Configuration();
		Path mapfile = new Path(mapfilename);

		Text key = new Text();
		Text val = new Text();

		MapFile.Writer writer = new MapFile.Writer(conf, mapfile, MapFile.Writer.keyClass(Text.class),
				MapFile.Writer.valueClass(Text.class));
		writer.setIndexInterval(1); // demo, default 128

		for (String[] pair : DATA) {
			key.set(pair[0]);
			val.set(pair[1]);
			writer.append(key, val);
		}
		IOUtils.closeStream(writer);
	}

	public static Text access(String mapfilename, String lookupkey) throws IOException {

		Configuration conf = new Configuration();
		Path mapfile = new Path(mapfilename);

		Text key = new Text(lookupkey);
		Text val = new Text();

		MapFile.Reader reader = new MapFile.Reader(mapfile, conf);
		reader.get(key, val);
		reader.close();

		return val;
	}

}
