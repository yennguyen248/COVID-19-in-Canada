/*SPLIT REGION_PROVINCE*/
data join;
set join;
drop temp len;
length Region $1024 Province $1024;
temp = kindexc("Region_province"n, "/");
len = length("Region_province"n);
if temp <= 0 then do;
Region = "Region_province"n;
Province = "";
end;
else do;
Region= ksubstr("Region_province"n, 1, temp-1);
Province = ksubstr("Region_province"n, temp+1, len-temp );
end;
run;
