# -*- coding:utf-8 -*-

import smartflow_lib.projector as pr

import json
import pandas as pd
from numpy import nan
from re import search
from datetime import datetime, date, timedelta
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
PATH_TO_DATA_NODES = path.join(CUR_PATH, '../data_collect/data/data_nodes')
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

        # Variables for anomaly detections
        self.nodes_anomaly = pd.DataFrame()
        self.rules_anomaly = pd.DataFrame()
        self.forest_anomaly = pd.DataFrame()

    def start_analysis(self):
        self.nodes_anomaly = self.__verify_nodes()
        self.rules_anomaly = self.__verify_rules()
        self.forest_anomaly = self.iso.iso_mean(self.mean_data.dropna())

        # ------ SAVE THE RESULTS FOR NODES ANALYSIS ------
        path_to_nodes_anomaly = path.join(
            CUR_PATH, 'results', 'nodes_anomaly', self.sensor, self.timeframe_str)
        if not path.exists(path_to_nodes_anomaly):
            makedirs(path_to_nodes_anomaly)

        json_name = 'nodes_anomaly.json'
        self.nodes_anomaly.to_json(path_or_buf=path.join(
            path_to_nodes_anomaly, json_name), orient='columns')

        # ------ SAVE THE RESULTS FOR RULES ANALYSIS ------
        path_to_rules_anomaly = path.join(
            CUR_PATH, 'results', 'rules_anomaly', self.sensor, self.timeframe_str)
        if not path.exists(path_to_rules_anomaly):
            makedirs(path_to_rules_anomaly)

        json_name = 'rules_anomaly.json'
        self.rules_anomaly.to_json(path_or_buf=path.join(
            path_to_rules_anomaly, json_name), orient='columns')

        # ------ SAVE THE RESULTS FOR ISOLATION FOREST ------
        path_to_forest_anomaly = path.join(
            CUR_PATH, 'results', 'isolation_forest', self.sensor, self.timeframe_str)
        if not path.exists(path_to_forest_anomaly):
            makedirs(path_to_forest_anomaly)

        json_name = 'isolation_forest_mean.json'
        self.forest_anomaly.to_json(path_or_buf=path.join(
            path_to_forest_anomaly, json_name), orient='columns')

    def display_chart(self, sensor):
        x = self.mean_data['Timestamps'].dropna()
        y = self.mean_data['Values'].dropna()

        x_anomaly = self.rules_anomaly['Timestamps']
        y_anomaly = self.rules_anomaly['Values']

        proj = pr.Projector(x, y, x_anomaly, y_anomaly,
                            sensor, self.timeframe_list)
        picture = proj._displayAnalyses()

        return picture

    def __verify_nodes(self):
        anomaly_dict = {'nodes': [], 'nb of anomalies': []}
        for node in self.node_data.columns:
            anomaly_dict['nodes'].append(node)
            anomaly_dict['nb of anomalies'].append(self.node_data[node].isna().sum())
        nodes_anomaly = pd.DataFrame(anomaly_dict)
        nodes_anomaly = nodes_anomaly.loc[nodes_anomaly['nb of anomalies'] != 0]

        return nodes_anomaly

    def __verify_rules(self):
        # Define the opening and closing time of the facility
        open_time = datetime.strptime('06:00', '%H:%M').time()
        close_time = datetime.strptime('19:30', '%H:%M').time()

        # Clone the mean_data dataframe to analyse it without causing change to it
        data_to_analyse = self.mean_data.dropna()

        if self.sensor == 'temperature':
            data_to_analyse['anomaly'] = data_to_analyse['Values'].apply(
                lambda x: -1 if (x > 30 or x < 10) else 1)
        elif self.sensor == 'humidity':
            data_to_analyse['anomaly'] = data_to_analyse['Values'].apply(
                lambda x: -1 if (x > 40 or x < 20) else 1)
        elif self.sensor == 'light':
            data_to_analyse['anomaly'] = data_to_analyse['Timestamps'].apply(lambda x: -1 if((datetime.strptime(x[11:19], '%H:%M:%S').time() < open_time or datetime.strptime(
                x[11:19], '%H:%M:%S').time() > close_time) and data_to_analyse['Values'].iloc[data_to_analyse[data_to_analyse['Timestamps'] == x].index].item() > 100) else 1)
        elif self.sensor == 'pir':
            data_to_analyse['anomaly'] = data_to_analyse['Timestamps'].apply(lambda x: -1 if((datetime.strptime(x[11:19], '%H:%M:%S').time() < open_time or datetime.strptime(
                x[11:19], '%H:%M:%S').time() > close_time) and data_to_analyse['Values'].iloc[data_to_analyse[data_to_analyse['Timestamps'] == x].index].item() > 0.0001) else 1)
        else:  # self.sensor == 'sound'
            data_to_analyse['anomaly'] = data_to_analyse['Values'].apply(
                lambda x: -1 if x >= 25 else 1)

        # Keep only the data considered as anomalies
        data_to_analyse = data_to_analyse.loc[data_to_analyse['anomaly'] == -1]
        # Getting rid of the columns 'anomaly which is no longer useful
        data_to_analyse = data_to_analyse.drop(columns='anomaly')
        print(data_to_analyse)
        return data_to_analyse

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
        path_to_sensor_nodes = path.join(PATH_TO_DATA_NODES, self.sensor)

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

            day_list_nodes = [f for f in listdir(path_to_sensor_nodes) if not path.isfile(
                path.join(path_to_sensor_nodes, f))]

            path_to_folder = path.join(
                path_to_sensor_nodes, day_list_nodes[-1])
            day_json_nodes = [f for f in listdir(path_to_folder)]

            path_to_node_1 = path.join(path_to_folder, day_json_nodes[0])
            with open(path_to_node_1, 'r') as data_node_1:
                data_nodes_1_raw = json.load(data_node_1)
            data_node_1.close()

            buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
            dict_node = {'Timestamps': [], self.nodes[0]: []}
            try:
                for dic in buckets:
                    dict_node['Timestamps'].append(
                        dic['timestamps'].get('value_as_string'))
                    dict_node[self.nodes[0]].append(dic['data']['value'])
            except IndexError:
                dict_node['Timestamps'].append(day_list_nodes[-1])
                dict_node[self.nodes[0]].append(nan)
            self.node_data = pd.DataFrame(dict_node)

            for node in self.nodes[1:]:
                path_to_node = path.join(
                    path_to_folder, day_json_nodes[self.nodes.index(node)])

                with open(path_to_node) as node_json:
                    data_nodes_raw = json.load(node_json)
                node_json.close()

                buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                sr = pd.Series([], name=node, dtype=float)
                for dic in buckets:
                    sr.loc[buckets.index(dic)] = dic['data']['value']

                self.node_data.insert(loc=len(self.node_data.columns),
                                      column=sr.name, value=sr)

        elif self.timeframe_str == "week":
            path_to_week = path.join(
                PATH_TO_TIMEFRAME, 'mean', self.sensor, 'week')
            file_list = [f for f in listdir(path_to_week)]
            last_week = file_list[-1]

            path_to_json = path.join(path_to_week, last_week)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.mean_data = pd.DataFrame(json_file)

            path_to_nodes_week = path.join(
                PATH_TO_TIMEFRAME, 'nodes', self.sensor, 'week')
            file_list = [f for f in listdir(path_to_nodes_week)]
            last_week = file_list[-1]

            path_to_json = path.join(path_to_nodes_week, last_week)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.node_data = pd.DataFrame(json_file)

        elif self.timeframe_str == "month":
            path_to_month = path.join(
                PATH_TO_TIMEFRAME, 'mean', self.sensor, 'month')
            file_list = [f for f in listdir(path_to_month)]
            last_month = file_list[-1]

            path_to_json = path.join(path_to_month, last_month)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.mean_data = pd.DataFrame(json_file)

            path_to_nodes_month = path.join(
                PATH_TO_TIMEFRAME, 'nodes', self.sensor, 'month')
            file_list = [f for f in listdir(path_to_nodes_month)]
            last_month = file_list[-1]

            path_to_json = path.join(path_to_nodes_month, last_month)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.node_data = pd.DataFrame(json_file)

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

            path_to_nodes_trimester = path.join(
                PATH_TO_TIMEFRAME, 'nodes', self.sensor, 'trimester')
            file_list = [f for f in listdir(path_to_nodes_trimester)]
            last_trimester = file_list[-1]

            path_to_json = path.join(path_to_nodes_trimester, last_trimester)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.node_data = pd.DataFrame(json_file)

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

            path_to_nodes_semester = path.join(
                PATH_TO_TIMEFRAME, 'nodes', self.sensor, 'semester')
            file_list = [f for f in listdir(path_to_nodes_semester)]
            last_semester = file_list[-1]

            path_to_json = path.join(path_to_nodes_semester, last_semester)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.node_data = pd.DataFrame(json_file)

        elif self.timeframe_str == "year":
            path_to_year = path.join(
                PATH_TO_TIMEFRAME, 'mean', self.sensor, 'year')
            file_list = [f for f in listdir(path_to_year)]
            last_year = file_list[-1]

            path_to_json = path.join(path_to_year, last_year)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.mean_data = pd.DataFrame(json_file)

            path_to_nodes_year = path.join(
                PATH_TO_TIMEFRAME, 'nodes', self.sensor, 'year')
            file_list = [f for f in listdir(path_to_nodes_year)]
            last_year = file_list[-1]

            path_to_json = path.join(path_to_nodes_year, last_year)
            with open(path_to_json, 'r') as data:
                json_file = json.load(data)
            data.close()

            self.node_data = pd.DataFrame(json_file)
