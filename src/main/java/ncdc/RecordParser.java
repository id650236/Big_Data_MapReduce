package ncdc;

/**
 * (unvollständiger) Parser für NCDC Daten, vgl. Dokumentaion: FEDERAL CLIMATE COMPLEX DATA DOCUMENTATION FOR INTEGRATED
 * SURFACE DATA
 */

public class RecordParser {

    // Format of a National Climate Data Center record
    //
    // 000-003  0057
    // 004-009  332130 # USAF weather station identifier
    // 010-014  99999 # WBAN weather station identifier
    // 015-022  19500101 # observation date
    // 023-026  0300 # observation time
    // 027      4
    // 028-033  +51317 # latitude (degrees x 1000)
    // 034-040  +028783 # longitude (degrees x 1000)
    // 041-045  FM-12
    // 046-050  +0171 # elevation (meters)
    // 051-055  99999
    // 056-059  V020
    // 060-062  320 # wind direction (degrees)
    // 063      1 # quality code (2,3,6,7 sind “schlecht”)
    // 064      N
    // 065-068  0072 # wind speed in m/s
    // 069      1 # quality code (2,3,6,7 sind “schlecht”)
    // 070-074  00450 # sky ceiling height (meters)
    // 075      1 # quality code
    // 076      C
    // 077      N
    // 078-083  010000 # visibility distance (meters)
    // 084      1 # quality code
    // 085      N
    // 086      9
    // 087-091  -0128 # air temperature (degrees Celsius x 10)
    // 092      1 # quality code
    // 093-097  -0139 # dew point temperature (degrees Celsius x 10)
    // 098      1 # quality code
    // 099-103  10268 # atmospheric pressure (hectopascals x 10)
    // 104      1 # quality code

    private static final int WIND_DIRECTION_QUALITY_OFFSET = 63;
    private static final int WIND_SPEED_QUALITY_OFFSET = 69;
    private static final int SKY_CEILING_QUALITY_OFFSET = 75;
    private static final int VISIBILITY_QUALITY_OFFSET = 84;
    private static final int AIR_TEMPERATURE_QUALITY_OFFSET = 92;
    private static final int DEW_POINT_TEMPERATURE_QUALITY_OFFSET = 98;
    private static final int ATMOSPHERIC_PRESSURE_QUALITY_OFFSET = 104;

    private static final String USAF_STATION_MISSING = "999999";
    private static final int WBAN_STATION_MISSING = 99999;
    private static final int ELEVATION_MISSING = 9999;
    private static final int WIND_DIRECTION_MISSING = 999;
    private static final int WIND_SPEED_MISSING = 9999;
    private static final int SKY_CEILING_MISSING = 99999;
    private static final int VISIBILITY_MISSING = 999999;
    private static final int AIR_TEMP_MISSING = 9999;
    private static final int DEW_POINT_TEMP_MISSING = 9999;
    private static final int PRESSURE_MISSING = 9999;
    private static final int LATITUDE_MISSING = 99999;
    private static final int LONGITUDE_MISSING = 999999;
    private boolean valid;
    private String line;
    private String station;
    private String fullstation;
    private int wban;
    private int year;
    private int month;
    private int day;
    private int hour;
    private int min;
    private int lat;
    private int lng;
    private int elev;
    private int windDirection;
    private int windSpeed;
    private int skyCeiling;
    private int visibilityDistance;
    private int airtemp;
    private int dewPointTemp;
    private int atmosphericPressure;

    public void parse(String line) {
        valid = line.length() > 92;
        if (valid) {
            this.line = line;
            station = line.substring(4, 4 + 6); // air force
            wban = Integer.parseInt(line.substring(10, 10 + 5)); // army, navy 
            fullstation = line.substring(4, 4+6+5); // station+wban

            year = Integer.parseInt(line.substring(15, 15 + 4));
            month = Integer.parseInt(line.substring(19, 19 + 2));
            day = Integer.parseInt(line.substring(21, 21 + 2));

            hour = Integer.parseInt(line.substring(23, 23 + 2));
            min = Integer.parseInt(line.substring(25, 25 + 2));

            lat = parseWithPrefix(line.substring(28, 28 + 6));
            lng = parseWithPrefix(line.substring(34, 34 + 7));

            elev = parseWithPrefix(line.substring(46, 46 + 5));
            windDirection = Integer.parseInt(line.substring(60, 60 + 3));
            windSpeed = Integer.parseInt(line.substring(65, 65 + 4));
            skyCeiling = Integer.parseInt(line.substring(70, 70 + 5));
            visibilityDistance = Integer.parseInt(line.substring(78, 78 + 6));

            airtemp = parseWithPrefix(line.substring(87, 87 + 5));

            dewPointTemp = parseWithPrefix(line.substring(93, 93 + 5));

            atmosphericPressure = Integer.parseInt(line.substring(99, 99 + 5));
        }
    }

    public int parseWithPrefix(String number) {
        if (number.startsWith("+")) {
            return Integer.parseInt(number.substring(1));
        } else {
            return Integer.parseInt(number);
        }
    }

    public boolean isValid() {
        return valid;
    }

    /** US Air Force Station Number */
    public String getFullStation() { 
        return fullstation;
    }

    /** US Air Force Station Number */
    public String getStation() { 
        return station;
    }

    public int getStationNo() {
        return Integer.parseInt(station);
    }

    public boolean hasStation() {
        return !station.equals(USAF_STATION_MISSING);
    }

    /** Weather Bureau Army Navy Station Number */
    public int getWban() { 
        return wban;
    }

    public boolean hasWban() {
        return wban != WBAN_STATION_MISSING;
    }

    public int getYear() {
        return year;
    }

    public int getMonth() {
        return month;
    }

    public int getDay() {
        return day;
    }

    public int getHour() {
        return hour;
    }

    public int getMin() {
        return min;
    }

    /**
     * Returns that latitude value in thousands of degree. [-90000, 90000]
     */
    public int getLat() {
        return lat;
    }

    /**
     * Returns if a latitude value is available.
     */
    public boolean hasLat() {
        return lat != LATITUDE_MISSING;
    }

    /**
     * Returns that longitude value in thousands of degree. [-179999, 180000]
     */
    public int getLong() {
        return lng;
    }

    /**
     * Returns if a longitude value is available.
     */
    public boolean hasLong() {
        return lng != LONGITUDE_MISSING;
    }

    /**
     * Return if both latitude and longitude are available.
     */
    public boolean hasCoord() {
        return hasLong() && hasLat();
    }

    /**
     * Return the elevation in meter or 9999 if not present.
     *
     * @see #hasElevation()
     */
    public int getElevation() {
        return elev;
    }

    /**
     * Return if the elevation value is present.
     */
    public boolean hasElevation() {
        return elev != ELEVATION_MISSING;
    }

    /**
     * Return the wind direction in degrees [1-360] or 999 if not present.
     *
     * @see #isWindDirectionQualified()
     */
    public int getWindDirection() {
        return windDirection;
    }

    /**
     * Return if the wind direction value is present.
     */
    public boolean isWindDirectionQualified() {
        return windDirection != WIND_DIRECTION_MISSING && hasGoodQuality(WIND_DIRECTION_QUALITY_OFFSET);
    }

    /**
     * Return the wind speed in tenths of m/s or 9999 if not present.
     *
     * @see #isWindSpeedQualified()
     */
    public int getWindSpeed() {
        return windSpeed;
    }

    /**
     * Return if the wind speed value is present.
     */
    public boolean isWindSpeedQualified() {
        return windSpeed != WIND_SPEED_MISSING && hasGoodQuality(WIND_SPEED_QUALITY_OFFSET);
    }

    /**
     * Returns the sky ceiling height in meters or 99999 if not present.
     *
     * @see #isSkyCeilingQualified()
     */
    public int getSkyCeiling() {
        return skyCeiling;
    }

    /**
     * Return if the sky ceiling value is present.
     */
    public boolean isSkyCeilingQualified() {
        return skyCeiling != SKY_CEILING_MISSING && hasGoodQuality(SKY_CEILING_QUALITY_OFFSET);
    }

    /**
     * Returns the visibility distance in meters or 999999 if not present.
     *
     * @see #isVisibilityDistanceQualified()
     */
    public int getVisibilityDistance() {
        return visibilityDistance;
    }

    /**
     * Return if the visibility distance value is present.
     */
    public boolean isVisibilityDistanceQualified() {
        return visibilityDistance != VISIBILITY_MISSING && hasGoodQuality(VISIBILITY_QUALITY_OFFSET);
    }

    /**
     * Returns the air temperature in tenth of degrees celsius or 99999 if not present.
     *
     * @see #isAirTempQualified()
     */
    public int getAirtemp() {
        return airtemp;
    }

    /**
     * Return if the dew point temperature value is present.
     */
    public boolean isAirTempQualified() {
        return airtemp != AIR_TEMP_MISSING && hasGoodQuality(AIR_TEMPERATURE_QUALITY_OFFSET);
    }

    /**
     * Returns the dew point temperature in tenth of degrees celsius or 99999 if not present.
     *
     * @see #isDewPointTempQualified()
     */
    public int getDewPointTemp() {
        return dewPointTemp;
    }

    /**
     * Return if the dew point temperature value is present.
     */
    public boolean isDewPointTempQualified() {
        return dewPointTemp != DEW_POINT_TEMP_MISSING && hasGoodQuality(DEW_POINT_TEMPERATURE_QUALITY_OFFSET);
    }

    /**
     * Returns the atmospheric pressure in tenth of hectopascals or 99999 if not present.
     *
     * @see #isAtmosphericPressureQualified()
     */
    public int getAtmosphericPressure() {
        return atmosphericPressure;
    }

    /**
     * Return if the atmospheric pressure value is present.
     */
    public boolean isAtmosphericPressureQualified() {
        return atmosphericPressure != PRESSURE_MISSING && hasGoodQuality(ATMOSPHERIC_PRESSURE_QUALITY_OFFSET);
    }

    private boolean hasGoodQuality(int offset) {
        final char c = line.charAt(offset);
        return c == '0' || c == '1' || c == '4' || c == '5' || c == '9';
    }
}
