/* cap input rows for the captured run */
options obs=100;

/* stand-in for the CAS-loaded individual-level tables the script reads */
libname mycovid "%sysfunc(pathname(work))";

data mycovid.COVID_19_CANADA_CASE;
	input case_ID Health_region :$12. Province :$8. date_report :date9.;
	format date_report date9.;
	datalines;
1 Toronto ON 01MAR2020
2 Toronto ON 01MAR2020
3 Toronto ON 03MAR2020
4 Toronto ON 04MAR2020
5 Toronto ON 04MAR2020
6 Toronto ON 04MAR2020
7 Calgary AB 01MAR2020
8 Calgary AB 02MAR2020
9 Calgary AB 05MAR2020
10 Montreal QC 01MAR2020
11 Montreal QC 02MAR2020
12 Montreal QC 04MAR2020
;
run;

data mycovid.COVID_19_CANADA_DEATH;
	input death_ID Health_region :$12. Province :$8. date_report :date9.;
	format date_report date9.;
	datalines;
1 Toronto ON 02MAR2020
2 Toronto ON 04MAR2020
3 Toronto ON 04MAR2020
4 Calgary AB 02MAR2020
5 Montreal QC 02MAR2020
6 Calgary AB 05MAR2020
7 Montreal QC 04MAR2020
;
run;
