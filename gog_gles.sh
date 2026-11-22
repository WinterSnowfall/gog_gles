#!/bin/bash

DAYOFWEEK=$(date +"%u")
# change to your preferred day of the week
WEEKLYSCANDAY=6

cd scripts

# uncomment if you first want to
# back up the existing DB file
#./gog_db_schema.py -b

./gog_products_scan.py -n
./gog_products_scan.py -u
./gog_products_scan.py -e

./gog_builds_scan.py -u
./gog_builds_scan.py -p
./gog_builds_scan.py -d

./gog_products_scan.py -b

if [ $DAYOFWEEK = $WEEKLYSCANDAY ]
then
    ./gog_builds_scan.py -r

    ./gog_products_scan.py -c
    ./gog_products_scan.py -d

    ./gog_releases_scan.py -u
    ./gog_releases_scan.py -p
    ./gog_releases_scan.py -r

    ./gog_products_scan.py -r

    # uncomment if you want to generate statistical charts
    #./gog_plot_gen.py -t -f id
    #./gog_plot_gen.py -t -f release
    #./gog_plot_gen.py -d
    # only relevant if you set the correct cutoff_date
    #./gog_plot_gen.py -i
fi

# uncomment if you want to compact
# (vacuum) the updated DB file
#./gog_db_schema.py -v

cd ..

