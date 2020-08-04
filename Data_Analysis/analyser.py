# -*- coding:utf-8 -*-

import smartflow_lib.projector as pr

import pandas as pd
from datetime import date, timedelta
from os import path, listdir

"""Name of each sensor in Kibana
    sensor = "temperature"
    sensor = "humidity"
    sensor = "light"
    sensor = "pir"
    sensor = "sound"
"""

CUR_PATH = path.dirname(__file__)
PATH_TO_DATA_MEAN = path.join(CUR_PATH, '../data_collect/data/data_mean')


class Analyser:
    def __init__(self, sensor, config_nodes, timeframe, workflow_collector, workflow_forest):
        """
        :rtype: Analyser
        :type sensor: str
        :type config_nodes: list
        :type timeframe: str
        """
        self.sensor = sensor
        self.nodes = config_nodes
        self.timeframe_str = timeframe

        self.col = workflow_collector
        self.iso = workflow_forest

        self.mean_data = pd.DataFrame({'Timestamps': [], 'Sensors\' data': []})
        self.node_data = pd.DataFrame({'Timestamps': [], self.nodes[0]: []})

        for node in self.nodes:
            self.node_data[node] = []

    def start_analysis(self):
        pass

    def display_chart(self, sensor):

        x = self.mean_data['Timestamps']
        y = self.node_data['Values']

        proj = pr.Projector(x, y, sensor)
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
            timeframe = [end_str]

        elif self.timeframe_str == "week":
            day_iterator = end_date - timedelta(weeks=1)
            timeframe.append(str(day_iterator))
            while day_iterator != end_date:
                day_iterator += timedelta(days=1)
                timeframe.append(str(day_iterator))

        elif self.timeframe_str == "month":
            day_iterator = end_date - timedelta(weeks=4)
            timeframe.append(str(day_iterator))
            while day_iterator != end_date:
                day_iterator += timedelta(days=1)
                timeframe.append(str(day_iterator))

        elif self.timeframe_str == "trimester":
            day_iterator = end_date - timedelta(weeks=13)
            timeframe.append(str(day_iterator))
            while day_iterator != end_date:
                day_iterator += timedelta(days=1)
                timeframe.append(str(day_iterator))

        elif self.timeframe_str == "semester":
            day_iterator = end_date - timedelta(weeks=26)
            timeframe.append(str(day_iterator))
            while day_iterator != end_date:
                day_iterator += timedelta(days=1)
                timeframe.append(str(day_iterator))

        elif self.timeframe_str == "year":
            day_iterator = end_date - timedelta(weeks=52)
            timeframe.append(str(day_iterator))
            while day_iterator != end_date:
                day_iterator += timedelta(days=1)
                timeframe.append(str(day_iterator))

        return timeframe

    def __update_DataFrames(self):
        timeframe = self.__set_timeframe()
        for time in timeframe:
            data_dic = self.col.collect_from_datalake(time=time)
            self.mean_data['Timestamps'].append(data_dic['Timestamps'])
            self.mean_data['Sensors\' data'].append(data_dic['Values'])

            data_dic_node = self.col.collect_from_datalake(time=time, config_node=self.nodes[0])
            self.node_data['Timestamps'].append(data_dic_node['Timestamps'])
            self.node_data[self.nodes[0]].append(data_dic_node['Values'])
            for node in self.nodes[1:]:
                data_dic_node = self.col.collect_from_datalake(time=time, config_node=node)
                self.node_data[node].append(data_dic_node['Values'])
