select date_trunc('month', l_shipdate), count(*)
from lineitem
where l_shipdate < date '1995-01-01'
group by 1
order by 1;
