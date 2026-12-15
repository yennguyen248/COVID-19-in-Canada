/*Reform Recover and Test for Province_level aggregation*/
/*Recovered*/
data rec;
set covid_recovered;
new_date=input(date_recovered,ddmmyy10.);
format new_date date9.;
drop date_recovered;
rename new_date=date_rec;
cum_rec_new=input(cumulative_recovered, comma12.0);
format cum_rec_new comma12.0;
drop cumulative_recovered;
rename cum_rec_new=cum_rec;
run;

data rec;
set rec;
format Prov_ABB $20.;
if province="Ontario" then Prov_ABB="ON";
else if province="Quebec" then Prov_ABB="QC";
else if province="Alberta" then Prov_ABB="AB";
else if province="BC" then Prov_ABB="BC";
else if province="Manitoba" then Prov_ABB="MB";
else if province="New Brunswick" then Prov_ABB="NB";
else if province="Saskatchewan" then Prov_ABB="SK";
else if province="Yukon" then Prov_ABB="YT";
else if province="NWT" then Prov_ABB="NT";
else if province="NL" then Prov_ABB="NL";
else if province="PEI" then Prov_ABB="PE";
else if province="Nova Scotia" then Prov_ABB="NS";
else if province="Nunavut" then Prov_ABB="NU";
else Prov_ABB=province;
run;

proc sql;
create table prep_rec as
select distinct Prov_ABB as Prov,
max(cum_rec) as Recovered
from work.rec
group by Prov;
quit;

/*Tests*/
data test;
set covid_test;
new_date=input(date_testing,ddmmyy10.);
format new_date date9.;
drop date_testing;
rename new_date=date_test;
cum_test_new=input(cumulative_testing, comma12.0);
format cum_test_new comma12.0;
drop cumulative_testing;
rename cum_test_new=cum_test;
run;

data test;
set test;
format Prov_ABB $20.;
if province="Ontario" then Prov_ABB="ON";
else if province="Quebec" then Prov_ABB="QC";
else if province="Alberta" then Prov_ABB="AB";
else if province="BC" then Prov_ABB="BC";
else if province="Manitoba" then Prov_ABB="MB";
else if province="New Brunswick" then Prov_ABB="NB";
else if province="Saskatchewan" then Prov_ABB="SK";
else if province="Yukon" then Prov_ABB="YT";
else if province="NWT" then Prov_ABB="NT";
else if province="NL" then Prov_ABB="NL";
else if province="PEI" then Prov_ABB="PE";
else if province="Nova Scotia" then Prov_ABB="NS";
else if province="Nunavut" then Prov_ABB="NU";
else Prov_ABB=province;
run;

proc sql;
create table prep_test as
select distinct Prov_ABB as Prov,
max(cum_test) as Tests
from work.test
group by Prov;
quit;

