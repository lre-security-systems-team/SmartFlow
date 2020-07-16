# -*- coding:utf-8 -*-

""" Extract iBat sensors data from Elasticsearch indices """

import config as cfg
from elasticsearch import Elasticsearch
import urllib3

"""Name of each sensor in Kibana
        sensor = "temperature"
        sensor = "humidity"
        sensor = "light"
        sensor = "pir"
        sensor = "sound"
    """

conf = cfg.Config()

class Collector:
    def __init__(self, sensor=conf.sensors[0]):
        self.__server = conf.idServer['SERVER']
        self.__login = conf.idServer['LOGIN']
        self.__password = conf.idServer['PASSWORD']

        self.sensor = sensor

        self.__raw_data = {}
        self._data_dic = {}

    def _collect_from_datalake(self, conf_node=None):
        """
        sensor: argument to select which kind of sensor is in the query
        By default, select the first sensor on the list in the Config class

        conf_node: bool to select if we make a query on a specific node of the system or on the mean value of the system
        if not specified at initialisation of the class, takes the value None and a query for the whole system is made
        Else, if a node is specified, it will make a query for the node

        verify if a file has been already created today
        if no files created today, call export.py (using os.system(python path/to/export.py))
        if a node is specified:
            call __get_nodedata()
        else:
            call __get_meandata()
        """

        if conf_node != None:
            query = self.__get_nodedata(conf_node)
        else:
            query = self.__get_meandata

        # Disable warning for self-signed certificats
        urllib3.disable_warnings()

        # Connect to Elasticsearch cluster
        try:
            es = Elasticsearch(
                [self.__server],
                http_auth=(self.__login, self.__password),
                port=8443,
                use_ssl=True,
                verify_certs=False
            )
            print("Connected", es.info())
        except Exception as ex:
            print("Error:", ex)

        # Search request
        self.__raw_data = es.search(index="ibat-*", body=query, size=0)

        # Isolating the sensor's data in a dictionary
        temp = self.__raw_data['aggregations']['sensor']['buckets']
        self._data_dic = {'timestamps': [], 'values': []}

        for dic in temp:
            self._data_dic['timestamps'].append(dic['timestamps']['value_as_string'])
            self._data_dic['values'].append(dic['data']['value'])

        print("\n")
        return self._data_dic  # return the dictionary

    @property
    def __get_meandata(self):
        """query_mean
        Query to get the data of a sensor in a daily frame
        Take the mean value of the data in a 5min interval on every nodes
        Do a mean value of every nodes"""

        query_mean = {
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
                "sensor": {
                    "date_histogram": {
                        "interval": "5m",
                        "field": "@timestamp",
                        "min_doc_count": 0,
                        "format": "epoch_millis"
                    },
                    "aggs": {
                        "timestamps": {
                            "avg": {"field": "@timestamp"}
                        },
                        "data": {
                            "avg": {"field": self.sensor}
                        }
                    }
                }
            }
        }
        return query_mean

    @property
    def __get_nodedata(self, conf_node):
        """query_node
        Query to get the data of a sensor in a daily frame
        Take the mean value of the data in a 5min interval on a specific node
        """

        query_node = {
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
                        },
                        {
                            "query_string": {
                                "analyze_wildcard": True,
                                "query": conf_node
                            }
                        }]
                }
            },
            "aggs": {
                "sensor": {
                    "date_histogram": {
                        "interval": "5m",
                        "field": "@timestamp",
                        "min_doc_count": 0,
                        "format": "epoch_millis"
                    },
                    "aggs": {
                        "timestamps": {
                            "avg": {"field": "@timestamp"}
                        },
                        "data": {
                            "avg": {"field": self.sensor}
                        }
                    }
                }
            }
        }
        return query_node


if __name__ == '__main__':
    col = Collector()
