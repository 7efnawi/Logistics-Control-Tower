-- Acceptance criterion: Carrier scorecards must cover at least 3 distinct months.
select count(distinct scorecard_month) as month_count
from {{ ref('mart_carrier_scorecards') }}
having count(distinct scorecard_month) < 3
