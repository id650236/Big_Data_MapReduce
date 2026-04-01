package gpsjnm;

public class GasStation {
    private String id;      // UUID
    private double lat;     // Latitude
    private double lon;     // Longitude

    public GasStation(String id, double lat, double lon) {
        this.id = id;
        this.lat = lat;
        this.lon = lon;
    }

    public String getId() { return id; }
    public double getLat() { return lat; }
    public double getLon() { return lon; }

    /**
     * Parst eine Zeile aus gasstations.txt
     * Format: UUID\t?\tDatum\tName\tMarke\tStraße\tHausnr\tPLZ\tStadt\tBundesland\tLatitude\tLongitude
     */
    public static GasStation parse(String line) {
        String[] parts = line.split("\t");

        // Mindestens 12 Spalten benötigt
        if (parts.length >= 12) {
            try {
                String id = parts[0];                       // Spalte 1: UUID
                double lat = Double.parseDouble(parts[10]); // Spalte 11: Latitude
                double lon = Double.parseDouble(parts[11]); // Spalte 12: Longitude
                return new GasStation(id, lat, lon);
            } catch (NumberFormatException e) {
                // Ungültige Koordinaten → ignorieren
                return null;
            }
        }
        return null;
    }
}