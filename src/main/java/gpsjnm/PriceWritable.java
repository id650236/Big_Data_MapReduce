package gpsjnm;

import org.apache.hadoop.io.Writable;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class PriceWritable implements Writable {

    private double price;   // Dieselpreis in Zehnteleuro
    private double lat;     // Latitude der Tankstelle
    private double lon;     // Longitude der Tankstelle

    public PriceWritable() {
        this.price = 0.0;
        this.lat = 0.0;
        this.lon = 0.0;
    }

    public PriceWritable(double price, double lat, double lon) {
        this.price = price;
        this.lat = lat;
        this.lon = lon;
    }

    public double getPrice() { return price; }
    public double getLat() { return lat; }
    public double getLon() { return lon; }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeDouble(price);
        out.writeDouble(lat);
        out.writeDouble(lon);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        price = in.readDouble();
        lat = in.readDouble();
        lon = in.readDouble();
    }
}