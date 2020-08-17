# -*- coding:utf-8 -*-

import smartflow_lib.projector as pr

import json
import pandas as pd
from re import search
from datetime import date, timedelta
from os import path, listdir, makedirs

"""Name of each sensor in Kibana
    sensor = "temperature"
    sensor = "humidity"
    sensor = "light"
    sensor = "pir"
    sensor = "sound"
"""

CUR_PATH = path.dirname(__file__)
PATH_TO_DATA_MEAN = path.join(CUR_PATH, '../data_collect/data/data_mean')
PATH_TO_TIMEFRAME = path.join(CUR_PATH, '../data_collect/data/timeframe')

PATH_TO_CONFIG = path.join(CUR_PATH, "config.json")

with open(PATH_TO_CONFIG, 'r') as config_file:
    conf_file = json.load(config_file)
config_file.close()


class Analyser:
    def __init__(self, sensor, timeframe, workflow_collector, workflow_forest):
        """
        :rtype: Analyser
        :type sensor: str
        :type config_nodes: list
        :type timeframe: str
        """
        self.sensor = sensor
        self.nodes = conf_file.get("NODES")
        self.timeframe_str = timeframe
        self.timeframe_list = []

        self.mean_data = pd.DataFrame({'Timestamps': [], 'Values': []})
        self.node_data = pd.DataFrame({'Timestamps': [], self.nodes[0]: []})
        for node in self.nodes[1:]:
            self.node_data[node] = []

        self.__set_timeframe()

        self.col = workflow_collector
        self.iso = workflow_forest

        self.__update_DataFrames()

    def start_analysis(self):
        self.__verify_nodes
        self.__verify_rules
        anomaly = self.iso.iso_mean(self.mean_data)

        path_to_anomaly = path.join(CUR_PATH, 'results', 'isolation_forest', self.sensor, self.timeframe_str)
        if not path.exists(path_to_anomaly):
            makedirs(path_to_anomaly)

        json_name = 'isolation_forest_mean.json'
        anomaly.to_json(path_or_buf=path.join(path_to_anomaly, json_name), orient='columns')

    def display_chart(self, sensor):

        if self.timeframe_str == 'day':
            x = self.mean_data['Timestamps']
            y = self.mean_data['Values']

        elif self.timeframe_str == 'week':
            x = self.mean_data['Timestamps'].iloc[self.mean_data.index % 6 == 0]
            y = self.mean_data['Values'].iloc[self.mean_data.index % 6 == 0]

        elif self.timeframe_str == 'month':
            x = self.mean_data['Timestamps'].iloc[self.mean_data.index % 31 == 0]
            y = self.mean_data['Values'].iloc[self.mean_data.index % 31 == 0]

        elif self.timeframe_str == 'trimester':
            x = self.mean_data['Timestamps'].iloc[self.mean_data.index % 92 == 0]
            y = self.mean_data['Values'].iloc[self.mean_data.index % 92 == 0]

        elif self.timeframe_str == 'semester':
            x = self.mean_data['Timestamps'].iloc[self.mean_data.index % 183 == 0]
            y = self.mean_data['Values'].iloc[self.mean_data.index % 183 == 0]

        elif self.timeframe_str == 'year':
            x = self.mean_data['Timestamps'].iloc[self.mean_data.index % 364 == 0]
            y = self.mean_data['Values'].iloc[self.mean_data.index % 364 == 0]

        else:
            x = self.mean_data['Timestamps']
            y = self.mean_data['Values']

        proj = pr.Projector(x, y, sensor, self.timeframe_list)
        picture = proj._displayAnalyses()

        return picture

    def __verify_nodes(self, nodes_list):
        pass

    def __verify_rules(self):
        pass

    def __set_timeframe(self):
        path_to_data_check = path.join(PATH_TO_DATA_MEAN, self.sensor)

        list_dir = [folder for folder in listdir(path_to_data_check) if
                    not path.isfile(path.join(path_to_data_check, folder))]
        end_str = list_dir[-1]

        # Turning the str type date into datetime format
        # Useful for iteration later
        year = int(end_str[:4])
        month = int(end_str[5:7])
        day = int(end_str[8:])
        end_date = date(year=year, month=month, day=day)

        timeframe = []
        if self.timeframe_str == "day":
            day_iterator = end_date

        elif self.timeframe_str == "week":
            day_iterator = end_date - timedelta(days=6)

        elif self.timeframe_str == "month":
            day_iterator = end_date - timedelta(days=30)

        elif self.timeframe_str == "trimester":
            day_iterator = end_date - timedelta(days=91)

        elif self.timeframe_str == "semester":
            day_iterator = end_date - timedelta(days=182)

        elif self.timeframe_str == "year":
            day_iterator = end_date - timedelta(days=364)

        else:  # set the timeframe to "day" by default
            day_iterator = end_date

        timeframe.append(str(day_iterator))
        while day_iterator != end_date:
            day_iterator += timedelta(days=1)
            timeframe.append(str(day_iterator))

        self.timeframe_list = timeframe

    def __update_DataFrames(self):
        path_to_mean_sensor = path.join(PATH_TO_DATA_MEAN, self.sensor)

        if self.timeframe_str == "day":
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

            my_dict = {'Timestamps': [], 'Values': []}
            for dic in temp:
                my_dict['Timestamps'].append(
                    dic['timestamps'].get('value_as_string'))
                my_dict['Values'].append(dic['data']['value'])

            self.mean_data = pd.DataFrame(my_dict)

        elif self.timeframe_str == "week":
            path_to_week = path.join(PATH_TO_TIMEFRAME, 'mean', self.sensor, 'week')
            file_list = [f for f in listdir(path_to_week)]
            last_week = file_list[-1]

            path_to_json = path.join(path_to_week, last_week)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.mean_data = pd.DataFrame(json_file)

        elif self.timeframe_str == "month":
            path_to_month = path.join(PATH_TO_TIMEFRAME, 'mean', self.sensor, 'month')
            file_list = [f for f in listdir(path_to_month)]
            last_month = file_list[-1]

            path_to_json = path.join(path_to_month, last_month)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.mean_data = pd.DataFrame(json_file)

        elif self.timeframe_str == "trimester":
            path_to_trimester = path.join(
                PATH_TO_TIMEFRAME, 'mean', self.sensor, 'trimester')
            file_list = [f for f in listdir(path_to_trimester)]
            last_trimester = file_list[-1]

            path_to_json = path.join(path_to_trimester, last_trimester)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.mean_data = pd.DataFrame(json_file)

        elif self.timeframe_str == "semester":
            path_to_semester = path.join(
                PATH_TO_TIMEFRAME, 'mean', self.sensor, 'semester')
            file_list = [f for f in listdir(path_to_semester)]
            last_semester = file_list[-1]

            path_to_json = path.join(path_to_semester, last_semester)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.mean_data = pd.DataFrame(json_file)

        elif self.timeframe_str == "year":
            path_to_year = path.join(PATH_TO_TIMEFRAME, 'mean', self.sensor, 'year')
            file_list = [f for f in listdir(path_to_year)]
            last_year = file_list[-1]

            path_to_json = path.join(path_to_year, last_year)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.mean_data = pd.DataFrame(json_file)

        else:  # set the timeframe to "day" by default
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

            my_dict = {'Timestamps': [], 'Values': []}
            for dic in temp:
                my_dict['Timestamps'].append(
                    dic['timestamps'].get('value_as_string'))
                my_dict['Values'].append(dic['data']['value'])

            self.mean_data = pd.DataFrame(my_dict)
