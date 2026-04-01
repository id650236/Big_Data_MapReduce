package types;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;

import org.apache.hadoop.io.WritableComparable;

public class DoubleArrayWritable implements
		WritableComparable<DoubleArrayWritable>, Cloneable {

	private int label;
	private double[] data;

	public DoubleArrayWritable() {
	}

	public DoubleArrayWritable(int l,double... values) {
		label = l;
		data = values.clone();
	}

	public DoubleArrayWritable(int n) {
		data = new double[n];
	}

	@Override
	public void write(DataOutput out) throws IOException {
		out.writeInt(label);
		out.writeInt((data == null) ? 0 : data.length);
		for (double d : data)
			out.writeDouble(d);
	}

	@Override
	public void readFields(DataInput in) throws IOException {
		label = in.readInt();
		int length = in.readInt();
		data = null;
		if (length > 0) {
			data = new double[length];
			for (int i = 0; i < length; ++i)
				data[i] = in.readDouble();
		}
	}

	@Override
	public int hashCode() {
	    return Arrays.hashCode(data);
	}

	public int getLabel() {
		return label;
	}

	public double getData(int i) {
		return data[i];
	}

	public void setLabel(int l) {
		label=l;
	}

	public void set(int i,double v) {
		data[i]=v;
	}

	public void add(int i,double v) {
		data[i]+=v;
	}

	public void clear() {
		Arrays.fill(data, 0);
	}

	@Override
	public int compareTo(DoubleArrayWritable o) {
		int s, i = 0;
		do {
			s = (int) Math.signum(this.data[i] - o.data[i]);
		} while ((++i < data.length) && (s == 0));
		return s;
	}
	
	public boolean equals(Object o) {
		if (!(o instanceof DoubleArrayWritable)) return false;
		return compareTo((DoubleArrayWritable)o)==0;
	}

	public Object clone() {
		return new DoubleArrayWritable(label,this.data);
	}

	public String toString() {
		return label+"\t"+Arrays.toString(data);
	}
}
