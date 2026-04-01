package datmrs;

import org.apache.hadoop.io.WritableComparable;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;

public class StationStatsWritable implements WritableComparable<StationStatsWritable> {

    // 6 Bins: [T1, T2-23, T24, T25-47, T48, T>48]
    private long[] bins = new long[6];

    public StationStatsWritable() {
        Arrays.fill(bins, 0);
    }

    public StationStatsWritable(long count1, long count2_23, long count24,
                                 long count25_47, long count48, long count48plus) {
        bins[0] = count1;
        bins[1] = count2_23;
        bins[2] = count24;
        bins[3] = count25_47;
        bins[4] = count48;
        bins[5] = count48plus;
    }

    // Hinzufügen einer Zählung basierend auf Anzahl Messungen pro Tag
    public void addCount(int messungen) {
        if (messungen == 1) {
            bins[0]++;
        } else if (messungen >= 2 && messungen <= 23) {
            bins[1]++;
        } else if (messungen == 24) {
            bins[2]++;
        } else if (messungen >= 25 && messungen <= 47) {
            bins[3]++;
        } else if (messungen == 48) {
            bins[4]++;
        } else if (messungen > 48) {
            bins[5]++;
        }
    }

    // Zwei StationStats addieren (für Reducer)
    public void add(StationStatsWritable other) {
        for (int i = 0; i < 6; i++) {
            this.bins[i] += other.bins[i];
        }
    }

    // Für die Ausgabe als Text
    public String toOutputString() {
        return bins[0] + "\t" + bins[1] + "\t" + bins[2] + "\t" +
               bins[3] + "\t" + bins[4] + "\t" + bins[5];
    }

    // Getter für Region-Aggregation
    public long getBin(int i) { return bins[i]; }

    @Override
    public void write(DataOutput out) throws IOException {
        for (int i = 0; i < 6; i++) {
            out.writeLong(bins[i]);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        for (int i = 0; i < 6; i++) {
            bins[i] = in.readLong();
        }
    }

    @Override
    public int compareTo(StationStatsWritable other) {
        return Long.compare(this.bins[2], other.bins[2]); // nach T24 sortieren
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof StationStatsWritable)) return false;
        StationStatsWritable other = (StationStatsWritable) o;
        return Arrays.equals(this.bins, other.bins);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(bins);
    }

    @Override
    public String toString() {
        return toOutputString();
    }
}