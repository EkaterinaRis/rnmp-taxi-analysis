package rnms.home;

public class TaxiEvent {
    public int VendorID;
    public String tpep_pickup_datetime;
    public String tpep_dropoff_datetime;
    public int passenger_count;
    public double trip_distance;
    public int RatecodeID;
    public String store_and_fwd_flag;
    public int PULocationID;
    public int DOLocationID;
    public int payment_type;
    public double fare_amount;
    public double extra;
    public double mta_tax;
    public double tip_amount;
    public double tolls_amount;
    public double improvement_surcharge;
    public double total_amount;
    public double congestion_surcharge;
    public double Airport_fee;
    public double cbd_congestion_fee;
    public String request_source;

    public long timestamp;    
    public long arrivalTime;

    public TaxiEvent() {}

    @Override
    public String toString() {
        return String.format(
            "Taxi Vendor=%d PU=%d DO=%d distance=%.2f miles fare=%.2f total=%.2f pickup=%s dropoff=%s arrived=%s (+%.1f s)",
            VendorID,
            PULocationID,
            DOLocationID,
            trip_distance,
            fare_amount,
            total_amount,
            tpep_pickup_datetime,
            tpep_dropoff_datetime,
            Common.time(arrivalTime),
            (arrivalTime - timestamp) / 1000.0
        );
    }
}
