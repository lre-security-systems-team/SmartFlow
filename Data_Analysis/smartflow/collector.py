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


class Collector():

    def __init__(self, conf_node=None):
        self.__server = conf.idServer['SERVER']
        self.__login = conf.idServer['LOGIN']
        self.__password = conf.idServer['PASSWORD']
        # bool to select if we make a query on a specific node of the system or on the mean value of the system
        self.__node = conf_node if conf_node is not None else None

    def _collect_from_datalake(self):
        # verify if a file has been already created today
        # call __get_meandata()
        # if no file today: call __save_data()
        # call __get_nodedata()
        # if no file today: call __save_data()

        if self.__node != None:
            query = self.__get_nodedata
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
        raw_data = es.search(index="ibat-*", body=query, size=0)

        # Isolating the sensor's data in a dictionary
        temp = raw_data['aggregations']['sensor']['buckets']
        data_dic = {'timestamps': [], 'values': []}

        for dic in temp:
            data_dic['timestamps'].append(dic['timestamps']['value_as_string'])
            data_dic['values'].append(dic['data']['value'])

        print("\n")
        return data_dic  # return the dictionary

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
                            "avg": {"field": "temperature"}
                        }
                    }
                }
            }
        }
        return query_mean

    @property
    def __get_nodedata(self):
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
                                "query": self.__node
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
                            "avg": {"field": "temperature"}
                        }
                    }
                }
            }
        }
        return query_node

    def __save_data(self):
        pass

if __name__ == '__main__':
    col = Collector()