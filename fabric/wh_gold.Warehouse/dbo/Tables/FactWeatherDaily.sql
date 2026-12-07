CREATE TABLE [dbo].[FactWeatherDaily] (
    [date_key]           INT          NULL,
    [borough]            VARCHAR (50) NULL,
    [avg_temperature_c]  FLOAT (53)   NULL,
    [min_temperature_c]  FLOAT (53)   NULL,
    [max_temperature_c]  FLOAT (53)   NULL,
    [precipitation_mm]   FLOAT (53)   NULL,
    [wet_hours]          INT          NULL,
    [avg_wind_speed_kmh] FLOAT (53)   NULL,
    [hours_measured]     INT          NULL
);


GO