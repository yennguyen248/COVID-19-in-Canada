*******************************/*Calculate Cases by Day & Deaths by Day*/***********************************************;

/*Create aggregate datasets from individual-level Cases data*/
proc sql;
create table cases as select date_report as Date, Health_region as Region, 
Province as Province,count(distinct case_ID) as Number_cases
from mycovid.COVID_19_CANADA_CASE
group by Province, Region, Date;
quit;

proc sort data=cases out=cases nodupkey;
                by Region Province Date;
run;


/*Create aggregate datasets from individual-level Deaths data*/

proc sql;
create table deaths as select date_report as Date, Health_region as Region, 
Province as Province,count(distinct death_ID) as Number_deaths
from mycovid.COVID_19_CANADA_DEATH
group by Province, Region, Date;
quit;

proc sort data=deaths out=deaths nodupkey;
                by Region Province Date;
run;



/*Subset Cases RBD data*/

proc sql;
                create table have as select max(Date) as max_date format=date9., 
                                min(Date) as min_date format=date9., Date as Date, 
                                Number_cases as Value, cats(Region, '/', Province) as Name from 
                                work.cases;
quit;

proc sort data=have out=uni(keep=Name min_date max_date) nodupkey;
                by Name;
run;

data dumpData;
                set uni;
                format Date date9.;
                do i=min_date to max_date;
                                Date=i;
                                output;
                                drop i min_date max_date;
                end;
run;

proc sort data=have out=have;
                by Name Date;
run;

data prep;
                merge have dumpData;
                by Name Date;

                if value=. then
                                value=0;
                drop min_date max_date;
run;

data prep;
                set prep;
                rename Name=Region_Province date=Date
                                value=Count_confirmed_cases;
run;

data prep;
                set prep;
                by Region_Province Date;
                retain cum_case;

                if first.Region_Province then
                                cum_case=Count_confirmed_cases;
                else
                                cum_case=Count_confirmed_cases + cum_case;
run;

proc sort data=prep out=try;
                by Region_Province Date;
run;

data prep_case;
                set work.try;
                by Region_Province Date;
                format l_case 8. growth comma12.2;
                l_case=lag(cum_case);

                if first.Region_Province then
                                growth=0;

                if not first.Region_Province then
                                do;
                                                growth=(cum_case-l_case)/l_case;
                                end;
run;

/*Subset Deaths RBD data*/

proc sql;
                create table have as select max(Date) as max_date format=date9., 
                                min(Date) as min_date format=date9., Date as Date, 
                                Number_deaths as Value, cats(Region, '/', Province) as Name from 
                                work.deaths;
quit;

proc sort data=have out=uni(keep=Name min_date max_date) nodupkey;
                by Name;
run;

data dumpData;
                set uni;
                format Date date9.;

                do i=min_date to max_date;
                                Date=i;
                                output;
                                drop i min_date max_date;
                end;
run;

proc sort data=have out=have;
                by Name Date;
run;

data prep;
                merge have dumpData;
                by Name Date;

                if value=. then
                                value=0;
                drop min_date max_date;
run;

data prep;
                set prep;
                rename Name=Region_Province date=Date
                                value=Count_confirmed_deaths;
run;

data prep;
                set prep;
                by Region_Province Date;
                retain cum_death;

                if first.Region_Province then
                                cum_death=Count_confirmed_deaths;
                else
                                cum_death=Count_confirmed_deaths + cum_death;
run;

proc sort data=prep out=try;
                by Region_Province Date;
run;

data prep_death;
                set work.try;
                by Region_Province Date;
                format l_death 8. growth comma12.2;
                l_death=lag(cum_death);

                if first.Region_Province then
                                growth=0;

                if not first.Region_Province then
                                do;
                                                growth=(cum_death-l_death)/l_death;
                                end;
run;

/*Aggregate to Region level for only Cases and Deaths*/

proc sql;
create table join as
select t1.Region_Province as Region_province,
t1.Date,t1.Count_confirmed_cases as cases,
t1.cum_case, t1.growth as growth_case,
t2.Region_province as Reg_Prov_1,
t2.Date as date1, t2.count_confirmed_deaths as deaths,
t2.cum_death,t2.growth as growth_deaths
from prep_case t1 left join prep_death t2 on (t1.Region_province=t2.region_province)
and (t1.date=t2.date);
quit;
run;

data join;
set join;
drop Reg_Prov_1 date1;
run;
