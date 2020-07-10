#!/bin/bash

cd ~/python-env
source ~/python-env/elasticsearch/bin/activate

date_today=$(date +%Y-%m-%d)
date_ant_yes=$(date -d "-2 day" +%Y-%m-%d)
date_yesterday=$(date -d "-1 day" +%Y-%m-%d)

sed -i -e "s/$date_yesterday/$date_today/g" /home/rag/python-env/export.py
sed -i -e "s/$date_ant_yes/$date_yesterday/g" /home/rag/python-env/export.py

python ./export.py >> exportdata
