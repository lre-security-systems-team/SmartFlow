# -*- coding:utf-8 -*-

import smartflow_lib.projector as pr

import json
import pandas as pd
from re import search
from os import path, listdir
from datetime import date, timedelta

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
        pass

    def display_chart(self, sensor):

        x = self.mean_data['Timestamps']
        y = self.mean_data['Values']

        proj = pr.Projector(x, y, sensor, self.timeframe_list)
        picture = proj._displayAnalyses()

        return picture

    def __verify_nodes(self, nodes_list):
        pass

    def __verify_rules(self):
        pass

    def __isolation_forest(self):
        # call forest._iso_mean()
        # call forest._iso_node()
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
            day_iterator = end_date - timedelta(weeks=4)

        elif self.timeframe_str == "trimester":
            day_iterator = end_date - timedelta(weeks=13)

        elif self.timeframe_str == "semester":
            day_iterator = end_date - timedelta(weeks=26)

        elif self.timeframe_str == "year":
            day_iterator = end_date - timedelta(weeks=52)

        else:  # set the timeframe to "day" by default
            day_iterator = end_date

        timeframe.append(str(day_iterator))
        while day_iterator != end_date:
            day_iterator += timedelta(days=1)
            timeframe.append(str(day_iterator))

        self.timeframe_list = timeframe

    def __update_DataFrames(self):
        path_to_mean_sensor = path.join(PATH_TO_DATA_MEAN, self.sensor)

        path_to_timeframe_sensor = path.join(PATH_TO_TIMEFRAME, self.sensor)
        file_list = [f for f in listdir(path_to_timeframe_sensor)]

        if self.timeframe_str == "day":
            day_list = [f for f in listdir(path_to_mean_sensor) if not path.isfile(
                path.join(path_to_mean_sensor, f))]
            path_to_json = path.join(path_to_mean_sensor, day_list[-1])

            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            my_dict = {'Timestamps': [], 'Values': []}
            for dic in json_file:
                my_dict['Timestamps'].append(dic['Timestamps'])
                my_dict['Values'].append(dic['Values'])

            self.mean_data = pd.DataFrame(my_dict)

        elif self.timeframe_str == "week":
            for f in file_list:
                if search(r'^(week)(-|\w)*(.json)$', f):
                    week = f

            path_to_json = path.join(path_to_timeframe_sensor, week)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            my_dict = {'Timestamps': [], 'Values': []}
            for dic in json_file:
                my_dict['Timestamps'].append(dic['Timestamps'])
                my_dict['Values'].append(dic['Values'])

            self.mean_data = pd.DataFrame(my_dict)

        elif self.timeframe_str == "month":
            for f in file_list:
                if search(r'^(month)(-|\w)*(.json)$', f):
                    month = f

            path_to_json = path.join(path_to_timeframe_sensor, month)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            my_dict = {'Timestamps': [], 'Values': []}
            for dic in json_file:
                my_dict['Timestamps'].append(dic['Timestamps'])
                my_dict['Values'].append(dic['Values'])

            self.mean_data = pd.DataFrame(my_dict)

        elif self.timeframe_str == "trimester":
            for f in file_list:
                if search(r'^(trimester)(-|\w)*(.json)$', f):
                    trimester = f

            path_to_json = path.join(path_to_timeframe_sensor, trimester)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            my_dict = {'Timestamps': [], 'Values': []}
            for dic in json_file:
                my_dict['Timestamps'].append(dic['Timestamps'])
                my_dict['Values'].append(dic['Values'])

            self.mean_data = pd.DataFrame(my_dict)

        elif self.timeframe_str == "semester":
            for f in file_list:
                if search(r'^(semester)(-|\w)*(.json)$', f):
                    semester = f

            path_to_json = path.join(path_to_timeframe_sensor, semester)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            my_dict = {'Timestamps': [], 'Values': []}
            for dic in json_file:
                my_dict['Timestamps'].append(dic['Timestamps'])
                my_dict['Values'].append(dic['Values'])

            self.mean_data = pd.DataFrame(my_dict)

        elif self.timeframe_str == "year":
            for f in file_list:
                if search(r'^(year)(-|\w)*(.json)$', f):
                    year = f

            path_to_json = path.join(path_to_timeframe_sensor, year)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            my_dict = {'Timestamps': [], 'Values': []}
            for dic in json_file:
                my_dict['Timestamps'].append(dic['Timestamps'])
                my_dict['Values'].append(dic['Values'])

            self.mean_data = pd.DataFrame(my_dict)

        else:  # set the timeframe to "day" by default
            day_list = [f for f in listdir(path_to_mean_sensor) if not path.isfile(
                path.join(path_to_mean_sensor, f))]
            path_to_json = path.join(path_to_mean_sensor, day_list[-1])

            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            my_dict = {'Timestamps': [], 'Values': []}
            for dic in json_file:
                my_dict['Timestamps'].append(dic['Timestamps'])
                my_dict['Values'].append(dic['Values'])

            self.mean_data = pd.DataFrame(my_dict)
