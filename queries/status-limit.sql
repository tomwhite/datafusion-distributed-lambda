select *
from (
    select l_returnflag, l_linestatus
    from lineitem
    group by l_returnflag, l_linestatus
    limit 10
)
order by l_returnflag, l_linestatus;
