# -*- coding:utf-8 -*-

""" Extract iBat sensors data from Elasticsearch indices """

from elasticsearch import Elasticsearch
import urllib3

class Collector:
    SERVER = 'bics-es.u-strasbg.fr'
    LOGIN = 'bics'
    PASSWORD = 'LQ//Gpm8KM3nQex+gj9GqvW05jKp3yJ9YwEcYUWnzc0='
    

    def __init__(self, captor):
        self.captor = captor 

    """Nom de chaques capteurs sur Kibana
        captor = "temperature"
        captor = "humidity"
        captor = "light"
        captor = "pir"
        captor = "sound"
    """
    
    def get_data(self):
        """ Q_IBAT_DEMO
        Query to get the data of a captor in a daily frame
        Take the mean value of the data in a 5min interval on every nodes
        Do a mean value of every nodes
        
        """ 
        Q_IBAT_DEMO = {
            "size": 0,
            "query": {
                "bool": {
                    "filter": [
                    {
                        "range": {
                            "@timestamp": {
                                "gte": "now-1d/d",
                                "lte": "now/d"
                            }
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
                            "avg": {"field": self.captor}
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
                [self.SERVER],
                http_auth=(self.LOGIN, self.PASSWORD),
                port=8443,
                use_ssl=True,
                verify_certs=False
            )
            print("Connected", es.info())
        except Exception as ex:
            print("Error:", ex)
        
        # Search request
        result = es.search(index="ibat-*", body=Q_IBAT_DEMO, size=0)
        
        #Isolating the captor's data in a dictionary
        temp = result['aggregations']['2']['buckets']
        data_dic = {'key' : [], 'value' : []}
        for dic in temp:
            data_dic['key'].append(dic['key'])
            data_dic['value'].append(dic['1']['value'])
        
        print("\n")
        return data_dic #return the dictionary