data COVID_19;
	set confirmed(keep=province_state country_region lat long confirmed);
	set deaths(keep=deaths);
	set recovered(keep=recovered date group);
run;

data covid_19;
	set covid_19;
	by group;

	if country_region not in ("Mainland China","China") then
		do;
			incc=confirmed-lag1(confirmed);
			incd=deaths-lag1(deaths);
			incr=recovered-lag1(recovered);
		end;

	if first.group and country_region not in ("Mainland China","China") then
		do;
			incc=confirmed;
			incd=deaths;
			incr=recovered;
		end;

	drop group;
run;
