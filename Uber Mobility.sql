
-- =============================================================================
-- PROJECT  : Urban Mobility Analytics
-- VIEW     : dbo.vw_FactTrips
-- PURPOSE  : Semantic layer for Power BI reporting and KPI analysis
-- =============================================================================

CREATE OR ALTER VIEW dbo.vw_FactTrips
AS
SELECT
    -- Time Columns
    t.pickup_datetime  AS PickupTime, t.dropoff_datetime AS DropoffTime,
    DATEPART(HOUR, t.pickup_datetime) AS PickupHour,
    DATEPART(WEEKDAY, t.pickup_datetime) AS PickupDayOfWeek,
    DATEDIFF(
        MINUTE, t.pickup_datetime, t.dropoff_datetime) AS TripDurationMinutes,
    -- Operational Metrics
    CAST(t.trip_distance AS DECIMAL(10,2)) AS TripDistanceMiles,
    CAST(t.passenger_count AS INT) AS PassengerCount,
    -- Revenue Metrics
    CAST(t.fare_amount AS DECIMAL(10,2)) AS BaseFare,
    CAST(t.tip_amount AS DECIMAL(10,2)) AS TipAmount,
    CAST(t.total_amount AS DECIMAL(10,2)) AS TotalRevenue,
    -- Revenue Per Mile
    CAST(CASE
            WHEN t.trip_distance > 0 THEN t.total_amount / t.trip_distance
            ELSE 0
        END AS DECIMAL(10,2)) AS RevenuePerMile,
    -- Fare Per Minute
    CAST(CASE
            WHEN DATEDIFF(MINUTE, t.pickup_datetime, t.dropoff_datetime) > 0 
			THEN t.fare_amount /DATEDIFF(MINUTE, t.pickup_datetime,t.dropoff_datetime)
            ELSE 0
        END AS DECIMAL(10,4)) AS FarePerMinute,
    -- Distance Segments
    CASE
        WHEN t.trip_distance < 3 THEN 'Short Haul'
        WHEN t.trip_distance BETWEEN 3 AND 10 THEN 'Medium Haul'
        ELSE 'Long Haul'
    END AS DistanceSegment,
    -- Pickup Geography
    p_loc.Borough AS PickupBorough,
    p_loc.Zone AS PickupZone,
    -- Dropoff Geography
    d_loc.Borough AS DropoffBorough,
    d_loc.Zone AS DropoffZone
FROM dbo.stg_uber_trips t
LEFT JOIN dbo.dim_locations p_loc
    ON t.pickup_location_id = p_loc.LocationID
LEFT JOIN dbo.dim_locations d_loc
    ON t.dropoff_location_id = d_loc.LocationID
-- Remove invalid trip durations
WHERE DATEDIFF(MINUTE, t.pickup_datetime,t.dropoff_datetime) > 0;
GO

-- =============================================================================
-- VALIDATION QUERIES
-- =============================================================================

SELECT TOP 100 *
FROM dbo.vw_FactTrips;

SELECT COUNT(*) AS TotalRows
FROM dbo.vw_FactTrips;

SELECT
    PickupBorough,
    COUNT(*) AS RideCount,
    AVG(RevenuePerMile) AS AvgRevenuePerMile
FROM dbo.vw_FactTrips
GROUP BY PickupBorough
ORDER BY RideCount DESC;

SELECT
    DistanceSegment,
    COUNT(*) AS RideCount,
    AVG(TipAmount) AS AvgTip,
    AVG(FarePerMinute) AS AvgFarePerMin
FROM dbo.vw_FactTrips
GROUP BY DistanceSegment
ORDER BY RideCount DESC;