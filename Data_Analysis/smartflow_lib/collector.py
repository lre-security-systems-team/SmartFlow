# -*- coding:utf-8 -*-

""" Extract iBat sensors data from Elasticsearch indices """

import json
from re import search
from numpy import nan
from os import path, makedirs, listdir

# Set different useful paths
CUR_PATH = path.dirname(__file__)
PATH_TO_DATA_MEAN_DIRECTORY = path.join(
    CUR_PATH, "../../data_collect/data/data_mean")
PATH_TO_DATA_NODES_DIRECTORY = path.join(
    CUR_PATH, "../../data_collect/data/data_nodes")
PATH_TO_TIMEFRAME_MEAN = path.join(
    CUR_PATH, "../../data_collect/data/timeframe/mean")
PATH_TO_TIMEFRAME_NODES = path.join(
    CUR_PATH, "../../data_collect/data/timeframe/nodes")


class Collector:
    def __init__(self, sensor):
        self.__sensor = sensor
        self.__data_dict = {}

    def collect_from_datalake(self, time, config_node=None):
        """
        config_node: variable to select if we make a query on a specific node of the system or on the mean value of the system
        if not specified at initialisation of the class, takes the value None and a query for the whole system is made
        Else, if a node is specified, it will make a query for the node

        verify if a file has been already created today
        if no files created today, call export.py (using os.system(python path/to/export.py))
        if a node is specified:
            call __get_nodedata()
        else:
            call __get_meandata()

            :type time: str
            :type config_node: str
        """
        data_dic = {'Timestamps': [], 'Values': []}

        if config_node is None:
            self.__get_meandata(time)
        else:
            self.__get_nodedata(config_node, time)

        return self.__data_dict

    def __get_meandata(self, time):
        """
        Method to retrieve data from one type of sensor over one day
        """

        path_to_mean_sensor = path.join(
            PATH_TO_DATA_MEAN_DIRECTORY, self.__sensor)

        if time == 'day':
            day_list = [f for f in listdir(path_to_mean_sensor) if not path.isfile(
                path.join(path_to_mean_sensor, f))]

            day_json = [f for f in listdir(
                path.join(path_to_mean_sensor, day_list[-1]))]

            path_to_json = path.join(
                path_to_mean_sensor, day_list[-1], day_json[-1])
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()
            temp = json_file['aggregations']['sensor']['buckets']

            self.__data_dict = {'Timestamps': [], 'Values': []}
            try:
                self.__data_dict['Timestamps'].append(
                    dic['timestamps'].get('value_as_string'))
                self.__data_dict['Values'].append(dic['data']['value'])
            except IndexError:
                self.__data_dict['Timestamps'].append(day_list[-1])
                self.__data_dict['Values'].append(nan)
        else:
            path_to_timeframe = path.join(
                PATH_TO_TIMEFRAME_MEAN, self.__sensor, time)
            file_list = [f for f in listdir(path_to_timeframe)]
            last_timeframe = file_list[-1]

            path_to_json = path.join(path_to_timeframe, last_timeframe)
            with open(path_to_json, 'r') as data:
                self.__data_dict = json.load(data)
            data.close()

    def __get_nodedata(self, config_node):
        """
        Method to retrieve sensor type data from a node over one day
        """

        path_to_nodes_sensor = path.join(
            PATH_TO_DATA_MEAN_DIRECTORY, self.__sensor)

        day_list = [f for f in listdir(path_to_mean_sensor) if not path.isfile(
            path.join(path_to_mean_sensor, f))]

        day_json = [f for f in listdir(
            path.join(path_to_mean_sensor, day_list[-1]))]

        request = '^(\w|-)*' + \
            '(' + config_node[7:15] + config_node[17:-1] + '.json)$'

        i = 0
        match = False
        while not match:
            if search(request, day_json[i]):
                match = True
                json_file = day_json[i]
            else:
                i += 1

        path_to_json = path.join(path_to_nodes_sensor, day_list[-1], json_file)
        with open(path_to_json, 'r') as data:
            json_file = json.load(data)
        data.close()
        temp = json_file['aggregations']['sensor']['buckets']

        self.__data_dict = {'Timestamps': [], 'Values': []}
        try:
            self.__data_dict['Timestamps'].append(
                dic['timestamps'].get('value_as_string'))
            self.__data_dict['Values'].append(dic['data']['value'])
        except IndexError:
            self.__data_dict['Timestamps'].append(day_list[-1])
            self.__data_dict['Values'].append(nan)

    def __get_nodes(self, time):
        path_to_timeframe = path.join(
            PATH_TO_TIMEFRAME_NODES, self.__sensor, time)
        file_list = [f for f in listdir(path_to_timeframe)]
        last_timeframe = file_list[-1]

        path_to_json = path.join(path_to_timeframe, last_timeframe)
        with open(path_to_json, 'r') as data:
            self.__data_dict = json.load(data)
        data.close()
