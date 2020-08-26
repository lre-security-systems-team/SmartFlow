# -*- coding:utf-8 -*-

""" Extract iBat sensors data from Elasticsearch indices """

from elasticsearch import Elasticsearch
import urllib3

SERVER = 'bics-es.u-strasbg.fr'
LOGIN = 'my_login' 
PASSWORD = 'my_passwd' 

Q_IBAT_DEMO = {
    "size": 0,
    "query": {
        "bool": {
            "filter": [
            {
                "range": {
                    "@timestamp": {
                        "gte": "2019-03-01T00:00:00Z",
                        "lte": "2019-03-02T00:00:00Z"
                    }
                }
            },
            {
                "query_string": {
                    "analyze_wildcard": True,
                    "query": "node: \"zigduino\\-1\""
                }
            }]
        }
    },
    "aggs": {
        "2": {
            "date_histogram": {
                "interval": "5m",
                "field": "@timestamp",
                "min_doc_count":0,
                "format": "epoch_millis"
            },
            "aggs": {
                "1":{
                    "avg": {"field": "temperature"}
                }
            }
        }
    }
}

# Disable warning for self-signed certificats
urllib3.disable_warnings()

# Connect to Elasticsearch cluster
try:
    es = Elasticsearch(
        [SERVER],
        http_auth=(LOGIN, PASSWORD),
        port=8443,
        use_ssl=True,
        verify_certs=False
    )
    print("Connected", es.info())
except Exception as ex:
    print("Error:", ex)

# Search request
result = es.search(index="ibat-*", body=Q_IBAT_DEMO, size=0)
print(result)
