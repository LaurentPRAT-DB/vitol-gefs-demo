#!/bin/bash
# Cluster init script: install GRIB2 + geospatial deps
set -e

apt-get update -qq
apt-get install -y -qq libeccodes-dev libgeos-dev libproj-dev

pip install --quiet \
    cfgrib==0.9.14.1 \
    xarray==2024.11.0 \
    geopandas==1.0.1 \
    shapely==2.0.6 \
    pyproj==3.7.0 \
    s3fs==2024.10.0 \
    fsspec==2024.10.0 \
    requests==2.32.3

echo "GEFS deps installed"
