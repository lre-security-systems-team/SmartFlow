# -*- coding:utf-8 -*-

""" Extract iBat sensors data from Elasticsearch indices """

import json
from os import path

import importlib.util
import sys

# Set different useful paths
cur_path = path.dirname(__file__)
path_to_data_mean_directory = path.join(cur_path, "../../data_collect/data/data_mean")
path_to_data_nodes_directory = path.join(cur_path, "../../data_collect/data/data_nodes")
path_to_harvester = path.join(cur_path, '../../data_collect/harvester.py')

# Import harvester.py thanks to importlib.util and sys
spec = importlib.util.spec_from_file_location('harvester', path_to_harvester)
ha = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = ha
spec.loader.exec_module(ha)

har = ha.Harvest()


class Collector:
    def __init__(self, sensor):
        self.__sensor = sensor
        self.__raw_data = {}
        self._data_dic = {'Timestamps': [], 'Values': []}

    def _collect_from_datalake(self, config_node=None):
        """
        sensor: argument to select which kind of sensor is in the query

        config_node: bool to select if we make a query on a specific node of the system or on the mean value of the system
        if not specified at initialisation of the class, takes the value None and a query for the whole system is made
        Else, if a node is specified, it will make a query for the node

        verify if a file has been already created today
        if no files created today, call export.py (using os.system(python path/to/export.py))
        if a node is specified:
            call __get_nodedata()
        else:
            call __get_meandata()
        """

        har.fetch()

        if config_node is None:
            self.__get_meandata()
        else:
            self.__get_nodedata(config_node)

        temp = self.__raw_data['aggregations']['sensor']["buckets"]
        for dic in temp:
            self._data_dic['Timestamps'].append(dic['timestamps']['value_as_string'])
            self._data_dic['Values'].append(dic['data']['value'])

        return self._data_dic

    def __get_meandata(self):
        """
        Method to retrieve data from one type of sensor over one day
        """
        json_name = str(self.__sensor) + '.json'
        path_to_json = path.join(path_to_data_mean_directory, json_name)

        with open(path_to_json, 'r') as data_json:
            self.__raw_data = json.load(data_json)
        data_json.close()

    def __get_nodedata(self, config_node):
        """
        Method to retrieve sensor type data from a node over one day
        """
        json_name = str(self.__sensor) + '_' + str(config_node[7:15]) + str(config_node[17:-1]) + '.json'
        path_to_json = path.join(path_to_data_nodes_directory, json_name)

        with open(path_to_json, 'r') as data_json:
            self.__raw_data = json.load(data_json)
        data_json.close()


if __name__ == '__main__':
    col = Collector('temperature')
    col._collect_from_datalake()
