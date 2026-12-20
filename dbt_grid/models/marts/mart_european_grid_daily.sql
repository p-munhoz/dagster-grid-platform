with fr_spot as (
    select
        delivery_date,
        count(*) as fr_spot_intervals,
        round(cast(avg(price_eur_mwh) as numeric), 2) as fr_avg_spot_eur_mwh,
        round(cast(max(price_eur_mwh) as numeric), 2) as fr_max_spot_eur_mwh
    from {{ ref('stg_energy_charts_spot_prices') }}
    where bidding_zone = 'FR'
    group by delivery_date
),

se3_imbalance as (
    select
        delivery_date,
        count(*) as se3_imbalance_intervals,
        round(cast(avg(imbl_sales_price) as numeric), 2) as se3_avg_imbl_eur_mwh
    from {{ ref('stg_esett_imbalance_prices') }}
    where mba = 'SE3'
    group by delivery_date
),

se3_generation as (
    select
        delivery_date,
        round(cast(avg(total) as numeric), 2) as se3_avg_total_mw,
        round(cast(max(total) as numeric), 2) as se3_peak_total_mw
    from {{ ref('stg_esett_production_volumes') }}
    where mba = 'SE3'
    group by delivery_date
),

stockholm_weather as (
    select
        delivery_date,
        round(cast(avg(temperature_2m_c) as numeric), 2) as stockholm_avg_temp_2m_c,
        round(cast(avg(surface_pressure_hpa) as numeric), 2) as stockholm_avg_pressure_hpa
    from {{ ref('stg_open_meteo_weather') }}
    where site = 'stockholm'
    group by delivery_date
),

all_dates as (
    select delivery_date from fr_spot
    union
    select delivery_date from se3_imbalance
    union
    select delivery_date from se3_generation
    union
    select delivery_date from stockholm_weather
)

select
    d.delivery_date,
    s.fr_spot_intervals,
    s.fr_avg_spot_eur_mwh,
    s.fr_max_spot_eur_mwh,
    i.se3_imbalance_intervals,
    i.se3_avg_imbl_eur_mwh,
    g.se3_avg_total_mw,
    g.se3_peak_total_mw,
    w.stockholm_avg_temp_2m_c,
    w.stockholm_avg_pressure_hpa
from all_dates d
left join fr_spot s on d.delivery_date = s.delivery_date
left join se3_imbalance i on d.delivery_date = i.delivery_date
left join se3_generation g on d.delivery_date = g.delivery_date
left join stockholm_weather w on d.delivery_date = w.delivery_date
order by d.delivery_date
