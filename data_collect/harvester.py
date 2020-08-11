# -*- coding:utf-8 -*-

""" Extract iBat sensors data from Elasticsearch indices """

import json
import urllib3
from numpy import nan
from pandas import DataFrame, concat
from os import path, makedirs, listdir
from datetime import date, timedelta
from elasticsearch import Elasticsearch

CUR_PATH = path.dirname(__file__)
PATH_TO_CONFIG = path.join(CUR_PATH, "../Data_Analysis/config.json")
PATH_TO_CLUSTER_INFO = path.join(CUR_PATH, "data/cluster_info.json")
PATH_TO_DATA_MEAN = path.join(CUR_PATH, "data/data_mean")
PATH_TO_DATA_NODES = path.join(CUR_PATH, "data/data_nodes")

with open(PATH_TO_CONFIG, 'r') as config_file:
    config = json.load(config_file)


class Harvest:
    def __init__(self):
        self.__sensors = config.get("SENSORS")
        self.__nodes = config.get("NODES")
        self.__server = config.get("SERVER_ID")[0]
        self.__login = config.get("SERVER_ID")[1]
        self.__password = config.get("SERVER_ID")[2]

        self.__today = date.today()
        self.__yesterday = date.today() - timedelta(days=1)
        self.__last_day = config.get("FIRST_DAY_CLUSTER")

        config_file.close()

    # ------- GETTERS FOR TIME-RELATED VARIABLES -------
    @property
    def today(self):
        return self.__today

    @property
    def yesterday(self):
        return self.__yesterday

    @property
    def last_day(self):
        return self.__last_day

    # ------- SETTERS FOR TIME-RELATED VARIABLES -------
    @last_day.setter
    def last_day(self, last_date):
        self.__last_day = last_date

    # ------- METHODS TO RETRIEVE DATA FROM THE SERVER AND SAVE THEM IN .JSON -------
    def fetch(self):
        """
        call day_check to verify if the data are up-to-date
        if True:
            pass
        else:
            fetch the data on the server
        """

        day_bool = self.__day_check()
        if not day_bool:
            # Disable warning for self-signed certificates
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
                print("\nConnected to {}".format(self.__server))
                with open(PATH_TO_CLUSTER_INFO, 'w') as info_json:
                    json.dump(es.info(), info_json, indent=4)
                info_json.close()

            except Exception as ex:
                print("Error while connecting to {}".format(self.__server))
                with open(PATH_TO_CLUSTER_INFO, 'w') as info_json:
                    json.dump(str(ex), info_json, indent=4)
                info_json.close()

            date_matrix = self.__get_date_matrix()

            for i in range(len(date_matrix)):
                gte = date_matrix["gte"].iloc[i]
                lte = date_matrix["lte"].iloc[i]

                # Search request to retrieve the value of a sensor type on the whole system
                for sensor in self.__sensors:
                    raw_mean = es.search(
                        index="ibat-*", body=self.__fetch_mean(sensor, gte, lte), size=0)

                    # If needed, create the folders to save the json file
                    path_to_mean_directory = path.join(
                        CUR_PATH, "data/data_mean", sensor, gte[:10])
                    if not path.exists(path_to_mean_directory):
                        makedirs(path_to_mean_directory)

                    # Create the json file to save the daily data of a sensor type
                    json_name = gte[:10] + '_' + str(sensor) + '.json'
                    path_to_json = path.join(path_to_mean_directory, json_name)
                    with open(path_to_json, 'w') as mean_json:
                        json.dump(raw_mean, mean_json, indent=4)
                    mean_json.close()

                    for node in self.__nodes:
                        raw_node = es.search(
                            index="ibat-*", body=self.__fetch_nodes(sensor, node, gte, lte), size=0)

                        path_to_node_directory = path.join(
                            CUR_PATH, "data/data_nodes", sensor, gte[:10])
                        if not path.exists(path_to_node_directory):
                            makedirs(path_to_node_directory)

                        # Create the json file to save the daily data of a sensor type
                        # of a specific node
                        json_name = gte[:10] + "_" + str(sensor) + '_' + str(
                            node[7:15]) + str(node[17:-1]) + '.json'
                        path_to_json = path.join(
                            path_to_node_directory, json_name)
                        with open(path_to_json, 'w') as node_json:
                            json.dump(raw_node, node_json, indent=4)
                        node_json.close()

            self.__timeframe()

    def __day_check(self):
        """
        check if the data are up-to-date
        opens the file date.json to check the last time the connection was made
        if yesterday's date == last_fetch's date:
            return True
        else:
            return False
        """
        path_to_data_check = path.join(PATH_TO_DATA_MEAN, self.__sensors[0])

        try:
            list_dir = [folder for folder in listdir(path_to_data_check) if
                        not path.isfile(path.join(path_to_data_check, folder))]
            try:
                last_fetch_date = list_dir[-1]
            except IndexError:
                last_fetch_date = self.last_day
        except FileNotFoundError:
            last_fetch_date = self.last_day

        # Turning the str type date into datetime format
        # Useful for iteration later
        year = int(last_fetch_date[:4])
        month = int(last_fetch_date[5:7])
        day = int(last_fetch_date[8:])
        self.last_day = date(year=year, month=month, day=day)

        # Verify if the last connection was yesterday or not
        if self.last_day == self.yesterday:
            return True
        else:
            return False

    def __get_date_matrix(self):
        """
        Create a list filled with the date of every day 
        between the last time the data were retrieved and today
        The date are in str type to be used on elasticsearch request
        """
        # Initialise the list and an iterator with the date of the last connection to the server
        date_list = [str(self.last_day)]
        date_iterator = self.last_day

        while date_iterator != self.yesterday:
            date_iterator += timedelta(days=1)
            date_list.append(str(date_iterator))
            # 2020-05-01T00:00:00Z

        dic = {"gte": [], 'lte': []}

        for i in range(len(date_list)):

            dic['gte'].append(date_list[i] + 'T00:00:00Z')
            dic['lte'].append(date_list[i] + 'T23:59:59Z')

        date_matrix = DataFrame(dic)

        return date_matrix

    @staticmethod
    def __fetch_mean(sensor, gte, lte):
        """
        query_mean:
            Query to get the data of a sensor in a daily frame
            Take the mean value of the data in a 5min interval on every nodes
            Do a mean value of every nodes
        """
        query_mean = {
            "size": 0,
            "query": {
                "bool": {
                    "filter": [
                        {
                            "range": {
                                "@timestamp": {
                                    "gte": gte,
                                    "lte": lte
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
                            "avg": {"field": sensor}
                        }
                    }
                }
            }
        }
        return query_mean

    @staticmethod
    def __fetch_nodes(sensor, node, gte, lte):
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
                                    "gte": gte,
                                    "lte": lte
                                }
                            }
                        },
                        {
                            "query_string": {
                                "analyze_wildcard": True,
                                "query": node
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
                            "avg": {"field": sensor}
                        }
                    }
                }
            }
        }
        return query_node

    def __timeframe(self):
        for sensor in self.__sensors:
            # If needed, create the folders to save the json file
            path_to_timeframe = path.join(CUR_PATH, "data/timeframe", sensor)
            if not path.exists(path_to_timeframe):
                makedirs(path_to_timeframe)

            path_to_sensor_mean = path.join(PATH_TO_DATA_MEAN, sensor)
            list_dir_mean = [folder for folder in listdir(
                path_to_sensor_mean) if not path.isfile(path.join(path_to_sensor_mean, folder))]
            len_list_mean = len(list_dir_mean)

            week = DataFrame({'Timestamps': [], 'Values': []})
            month = DataFrame({'Timestamps': [], 'Values': []})
            trimester = DataFrame({'Timestamps': [], 'Values': []})
            semester = DataFrame({'Timestamps': [], 'Values': []})
            year = DataFrame({'Timestamps': [], 'Values': []})

            # Create a week.json
            for folder in list_dir_mean[len_list_mean-7:]:
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                daily_data_mean = {'Timestamps': [], 'Values': []}
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        daily_data_mean['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        daily_data_mean['Values'].append(dic['data']['value'])
                except IndexError:
                    daily_data_mean['Timestamps'].append(folder)
                    daily_data_mean['Values'].append(np.nan)

                temp_df = DataFrame(daily_data_mean)
                week = concat([week, temp_df], ignore_index=True)

            path_to_week = path.join(path_to_timeframe, 'week')
            if not path.exists(path_to_week):
                makedirs(path_to_week) 

            json_name = 'week_' + \
                list_dir_mean[len_list_mean-7] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_week, json_name)
           
            week.to_json(path_to_dump, orient='records')

            # Create a month.json
            for folder in list_dir_mean[len_list_mean-31:]:
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                daily_data_mean = {'Timestamps': [], 'Values': []}
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        daily_data_mean['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        daily_data_mean['Values'].append(dic['data']['value'])
                except IndexError:
                    daily_data_mean['Timestamps'].append(folder)
                    daily_data_mean['Values'].append(np.nan)
                temp_df = DataFrame(daily_data_mean)

                month = concat([month, temp_df], ignore_index=True)

            path_to_month = path.join(path_to_timeframe, 'month')
            if not path.exists(path_to_month):
                makedirs(path_to_month)

            json_name = 'month_' + \
                list_dir_mean[len_list_mean-31] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_month, json_name)
            month.to_json(path_to_dump, orient='records')

            # Create a trimester.json
            for folder in list_dir_mean[len_list_mean-92:]:
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                daily_data_mean = {'Timestamps': [], 'Values': []}
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        daily_data_mean['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        daily_data_mean['Values'].append(dic['data']['value'])
                except IndexError:
                    daily_data_mean['Timestamps'].append(folder)
                    daily_data_mean['Values'].append(np.nan)
                temp_df = DataFrame(daily_data_mean)

                trimester = concat([trimester, temp_df], ignore_index=True)

            path_to_trimester = path.join(path_to_timeframe, 'trimester')
            if not path.exists(path_to_trimester):
                makedirs(path_to_trimester)

            json_name = 'trimester_' + \
                list_dir_mean[len_list_mean-92] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_trimester, json_name)
            trimester.to_json(path_to_dump, orient='records')

            # Create a semester.json
            for folder in list_dir_mean[len_list_mean-183:]:
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                daily_data_mean = {'Timestamps': [], 'Values': []}
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        daily_data_mean['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        daily_data_mean['Values'].append(dic['data']['value'])
                except IndexError:
                    daily_data_mean['Timestamps'].append(folder)
                    daily_data_mean['Values'].append(np.nan)
                temp_df = DataFrame(daily_data_mean)

                semester = concat([semester, temp_df], ignore_index=True)

            path_to_semester = path.join(path_to_timeframe, 'semester')
            if not path.exists(path_to_semester):
                makedirs(path_to_semester)

            json_name = 'semester_' + \
                list_dir_mean[len_list_mean-183] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_semester, json_name)
            semester.to_json(path_to_dump, orient='records')

            # Create a year.json
            for folder in list_dir_mean[len_list_mean-365:]:
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                daily_data_mean = {'Timestamps': [], 'Values': []}
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        daily_data_mean['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        daily_data_mean['Values'].append(dic['data']['value'])
                except IndexError:
                    daily_data_mean['Timestamps'].append(folder)
                    daily_data_mean['Values'].append(np.nan)
                temp_df = DataFrame(daily_data_mean)

                year = concat([year, temp_df], ignore_index=True)

            path_to_year = path.join(path_to_timeframe, 'year')
            if not path.exists(path_to_year):
                makedirs(path_to_year)

            json_name = 'year_' + \
                list_dir_mean[len_list_mean-365] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_year, json_name)
            year.to_json(path_to_dump, orient='records')


if __name__ == '__main__':
    ha = Harvest()
    ha.fetch()
