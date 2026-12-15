/* cap input rows for the captured run */
options obs=100;

/* stand-in for the joined case/death table built earlier in the pipeline */
data join;
	length Region_province $40;
	input Region_province :$40. cases;
	datalines;
Toronto/ON 4
Calgary/AB 2
Montreal/QC 3
NoSlashRegion 1
;
run;
