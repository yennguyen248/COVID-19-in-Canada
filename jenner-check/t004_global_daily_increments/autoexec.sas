/* cap input rows for the captured run */
options obs=100;

/* stand-ins for the CSSE time series that the macro assembles */
data confirmed;
	input province_state :$12. country_region :$12. lat long group date :date9. confirmed;
	format date yymmdd10.;
	datalines;
. Canada 56.1 -106.3 1 22JAN2020 0
. Canada 56.1 -106.3 1 23JAN2020 2
. Canada 56.1 -106.3 1 24JAN2020 5
. China 35.0 103.8 2 22JAN2020 10
. China 35.0 103.8 2 23JAN2020 14
. China 35.0 103.8 2 24JAN2020 20
;
run;

data deaths;
	input deaths;
	datalines;
0
0
1
1
2
3
;
run;

data recovered;
	input recovered date :date9. group;
	format date yymmdd10.;
	datalines;
0 22JAN2020 1
0 23JAN2020 1
1 24JAN2020 1
0 22JAN2020 2
1 23JAN2020 2
2 24JAN2020 2
;
run;
