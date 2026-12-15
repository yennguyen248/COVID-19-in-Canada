/* cap input rows for the captured run */
options obs=100;

/* stand-in for the recovered time series the script loads from CAS */
data covid_recovered;
	input province :$14. date_recovered :$10. cumulative_recovered :$8.;
	datalines;
Ontario 01-03-2020 1
Ontario 02-03-2020 3
Quebec 01-03-2020 0
Quebec 02-03-2020 2
BC 01-03-2020 1
BC 02-03-2020 4
NWT 02-03-2020 1
PEI 02-03-2020 0
Repatriated 02-03-2020 2
;
run;

/* stand-in for the testing time series */
data covid_test;
	input province :$14. date_testing :$10. cumulative_testing :$12.;
	datalines;
Ontario 01-03-2020 1,200
Ontario 02-03-2020 2,350
Quebec 01-03-2020 800
Quebec 02-03-2020 1,500
BC 02-03-2020 640
NL 02-03-2020 90
Nunavut 02-03-2020 12
;
run;
