# -*- coding:utf-8 -*-

""" Extract iBat sensors data from Elasticsearch indices """

import json
import urllib3
from numpy import nan
import pandas
from os import path, makedirs, listdir
from datetime import date, timedelta
from elasticsearch import Elasticsearch
from cassandra.cluster import Cluster
from re import search
from os import path, listdir, makedirs
import pathlib
from datetime import datetime
import re
import findspark
findspark.init()
import pyspark_cassandra
import pyspark
from pyspark import *
from pyspark.sql import *
from pyspark.sql.functions import *
from py4j.protocol import Py4JJavaError

# Set different useful paths
CUR_PATH = path.dirname(__file__)
PATH_TO_CONFIG = path.join(CUR_PATH, "../Data_Analysis/config.json")
PATH_TO_CLUSTER_INFO = path.join(CUR_PATH, "data/cluster_info.json")
PATH_TO_DATA_MEAN = path.join(CUR_PATH, "data/data_mean")
PATH_TO_DATA_NODES = path.join(CUR_PATH, "data/data_nodes")

# Set the path to the configuration file
# and load it in a dictionary
with open(PATH_TO_CONFIG, 'r') as config_file:
    config = json.load(config_file)
config_file.close()

# ------ METHODS TO ADD DATA TO CASSANDRA FRON JSON FORMAT -------
def from_node_file_to_cassandra(node_file,session,table_name,sensor_nb):
    data = node_file['aggregations']['sensor']['buckets']
    count = 0
    futures = []
    for elm in data: # Pour chaque mesure du fichier
        #Modifier ici si le model des données a changé
        if str(elm['timestamps']['value']) != "None" :
            futures.append(session.execute_async("INSERT INTO " + table_name + " (key,\
                                                                    doc_count,\
                                                                    sensor_key,\
                                                                    value,\
                                                                    timestamps,\
                                                                    year,\
                                                                    month,\
                                                                    day)\
                                                                    VALUES (%s, %s, %s, %s,%s,%s,%s,%s)",
                                    (elm['key'], elm['doc_count'],int(sensor_nb),
                                     elm['data']['value'], elm['timestamps']['value'],
                                     int(datetime.fromtimestamp(elm['timestamps']['value']/1000).year),
                                     int(datetime.fromtimestamp(elm['timestamps']['value']/1000).month),
                                     int(datetime.fromtimestamp(elm['timestamps']['value']/1000).day))))
            count = count + 1
            if (count % 1000 == 0):
                for future in futures:
                    future.result()
    for future in futures:
            future.result()

class Harvest:
    """
    Extract iBat sensors data from Elasticsearch indices
    """
    def __init__(self):
        # List of the sensors to be imported from data server
        self.__sensors = config.get("SENSORS")
        # List of the nodes to be imported from data server
        self.__nodes = config.get("NODES")
        # The server IDs are obtained from a dictionary
        # with the server address, login and password
        # /!\ HARD-CODED FOR PROTOTYPING PURPOSE /!\
        self.__server = config.get("SERVER_ID")[0]
        self.__login = config.get("SERVER_ID")[1]
        self.__password = config.get("SERVER_ID")[2]

        # Time-related variables
        self.__today = date.today()
        self.__yesterday = date.today() - timedelta(days=1)

        # Initializes the date of the last update of the Data Lake
        # with the date of the first data present on the origin server.
        # This allows full data recovery if the Data Lake does not have any data yet
        self.__last_day = config.get("FIRST_DAY_CLUSTER")
        # Define the cassandra server address , localhost if none
        self.cluster = Cluster()
        # Define the cassandra keyspace
        self.__keyspace = config.get("KEYSPACE")
        self.session= self.cluster.connect(self.__keyspace)
        config_file.close()
        # Initialise spark
        self.conf=SparkConf()
        self.conf.set("spark.master","local[*]")
        self.conf.set("spark.app.name","exampleApp")
        self.sc= SparkContext.getOrCreate(conf=self.conf)
        self.sc.setLogLevel("ERROR")
        self.spark = SparkSession.builder.appName("SQL Example").master("local[*]")\
        .config("spark.sql.catalog.history", "com.datastax.spark.connector.datasource.CassandraCatalog")\
        .config("spark.cassandra.connection.host", "localhost")\
        .config("spark.sql.extensions", "com.datastax.spark.connector.CassandraSparkExtensions")\
        .getOrCreate()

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
                        if self.__nodes.index(node) <= 0 and self.__nodes.index(node) < 9:
                            json_name = gte[:10] + "_" + str(sensor) + '_' + str(
                                node[7:15]) + '0' + str(node[17:-1]) + '.json'
                        else:
                            json_name = gte[:10] + "_" + str(sensor) + '_' + str(
                                node[7:15]) + str(node[17:-1]) + '.json'

# Ajouter le node à la base cassandra au moment de la récolte
                        print("debug :" + json_name)
                        sensor_number = re.search('(\d+)', json_name[-7:-5]).group()
                        from_node_file_to_cassandra(raw_node,self.session,str(sensor),sensor_number)
################################################################################
                        path_to_json = path.join(
                            path_to_node_directory, json_name)
                        with open(path_to_json, 'w') as node_json:
                            json.dump(raw_node, node_json, indent=4)
                        node_json.close()
# Ajout de la dernière date récolté dans la table information
            #
            lte = date_matrix["lte"].iloc[len(date_matrix["lte"])-1]
            last_checked = datetime(year=int(lte[:4]),month=int(lte[5:7]),day=int(lte[8:10]),hour=23,minute=59,second=59)
            self.session.execute("CREATE TABLE IF NOT EXISTS information(part int,\
                                         id_info int,\
                                         label text,\
                                         update_timestamp double,\
                                         info_timestamp double,\
                                         PRIMARY KEY ((part,id_info,label),update_timestamp))\
                                         WITH CLUSTERING ORDER BY (update_timestamp DESC)")
            self.session.execute("INSERT INTO information(part,\
                                                          id_info,\
                                                          label,\
                                                          update_timestamp,\
                                                          info_timestamp)\
                                                           VALUES(%s,%s,%s,%s,%s)",
                                  (1,1,'last_fetch_date',
                                  datetime.timestamp(datetime.today()),
                                  datetime.timestamp(last_checked)))

################################################################################


            self.__timeframe_mean()
            #self.__timeframe_nodes()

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
        if config.get("DEEP_UPDATE") == "True":
            last_fetch_date = self.last_day
            year = int(str(last_fetch_date)[:4])
            month = int(str(last_fetch_date)[5:7])
            day = int(str(last_fetch_date)[8:])
            self.last_day = date(year=year, month=month, day=day)

        else:
            try:
                # select last fetch date from the information table
                tmsps=self.spark.sql('SELECT update_timestamp,info_timestamp FROM history.'
                        + self.__keyspace +'.information WHERE part = 1 AND id_info = 1').collect()
                # set the last fetch date as a date
                if tmsps[0][0] > tmsps[0][1]:
                    last_fetch_date= date.fromtimestamp(tmsps[0][0])
                else:
                    last_fetch_date= date.fromtimestamp(tmsps[0][1])
            #if the table is not found or the data isn't initialised
            except Py4JJavaError:
                tmsp=self.spark.sql('SELECT MAX(timestamps) FROM history.'
                        + self.__keyspace +'.humidity').collect()[0][0]
                last_fetch_date= date.fromtimestamp(tmsp/1000)
            except IndexError:
                last_fetch_date = self.last_day
            except FileNotFoundError:
                last_fetch_date = self.last_day

            self.last_day = last_fetch_date

        # Verify if the last data in the database are from today or not
        if self.last_day == self.today or self.last_day == self.yesterday :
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

        date_matrix = pandas.pandas.DataFrame(dic)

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

    def __timeframe_mean(self):
        for sensor in self.__sensors:
            # If needed, create the folders to save the json file
            path_to_timeframe = path.join(
                CUR_PATH, "data/timeframe/mean", sensor)

            if not path.exists(path_to_timeframe):
                makedirs(path_to_timeframe)

            path_to_sensor_mean = path.join(PATH_TO_DATA_MEAN, sensor)
            list_dir_mean = [folder for folder in listdir(
                path_to_sensor_mean) if not path.isfile(path.join(path_to_sensor_mean, folder))]
            len_list_mean = len(list_dir_mean)

            week = {'Timestamps': [], 'Values': []}
            month = {'Timestamps': [], 'Values': []}
            trimester = {'Timestamps': [], 'Values': []}
            semester = {'Timestamps': [], 'Values': []}
            year = {'Timestamps': [], 'Values': []}

            # Create a week.json
            if(len_list_mean >= 7):
                for folder in list_dir_mean[len_list_mean-7:]:
                    json_name = folder + '_' + sensor + '.json'
                    path_to_data = path.join(
                        path_to_sensor_mean, folder, json_name)
                    with open(path_to_data, 'r') as data:
                        daily_data_mean_raw = json.load(data)
                    data.close()
                    if 'aggregations' in daily_data_mean_raw:
                        buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                        try:
                            for dic in buckets:
                                week['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                week['Values'].append(dic['data']['value'])
                        except IndexError:
                            week['Timestamps'].append(folder)
                            week['Values'].append(nan)

                path_to_week = path.join(path_to_timeframe, 'week')
                if not path.exists(path_to_week):
                    makedirs(path_to_week)

                json_name = 'week_' + \
                    list_dir_mean[len_list_mean-7] + \
                    '_to_' + list_dir_mean[-1] + '.json'
                path_to_dump = path.join(path_to_week, json_name)

                with open(path_to_dump, 'w') as week_json:
                    json.dump(week, week_json, indent=4)
                week_json.close()


            # Create a month.json
            if(len_list_mean >= 31):
                for folder in list_dir_mean[len_list_mean-31:]:
                    json_name = folder + '_' + sensor + '.json'
                    path_to_data = path.join(
                        path_to_sensor_mean, folder, json_name)
                    with open(path_to_data, 'r') as data:
                        daily_data_mean_raw = json.load(data)
                    data.close()

                    if 'aggregations' in daily_data_mean_raw:
                        buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                        try:
                            for dic in buckets:
                                month['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                month['Values'].append(dic['data']['value'])
                        except IndexError:
                            month['Timestamps'].append(folder)
                            month['Values'].append(nan)


                path_to_month = path.join(path_to_timeframe, 'month')
                if not path.exists(path_to_month):
                    makedirs(path_to_month)

                json_name = 'month_' + \
                    list_dir_mean[len_list_mean-31] + \
                    '_to_' + list_dir_mean[-1] + '.json'
                path_to_dump = path.join(path_to_month, json_name)
                with open(path_to_dump, 'w') as month_json:
                    json.dump(month, month_json, indent=4)
                month_json.close()


            # Create a trimester.json
            if(len_list_mean >= 92):
                for folder in list_dir_mean[len_list_mean-92:]:
                    json_name = folder + '_' + sensor + '.json'
                    path_to_data = path.join(
                        path_to_sensor_mean, folder, json_name)
                    with open(path_to_data, 'r') as data:
                        daily_data_mean_raw = json.load(data)
                    data.close()

                    if 'aggregations' in daily_data_mean_raw:
                        buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                        try:
                            for dic in buckets:
                                trimester['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                trimester['Values'].append(dic['data']['value'])
                        except IndexError:
                            trimester['Timestamps'].append(folder)
                            trimester['Values'].append(nan)


                path_to_trimester = path.join(path_to_timeframe, 'trimester')
                if not path.exists(path_to_trimester):
                    makedirs(path_to_trimester)
                json_name = 'trimester_' + \
                    list_dir_mean[len_list_mean-92] + \
                    '_to_' + list_dir_mean[-1] + '.json'
                path_to_dump = path.join(path_to_trimester, json_name)
                with open(path_to_dump, 'w') as trimester_json:
                    json.dump(trimester, trimester_json, indent=4)
                trimester_json.close()


            # Create a semester.json
            if(len_list_mean >= 183):
                for folder in list_dir_mean[len_list_mean-183:]:
                    json_name = folder + '_' + sensor + '.json'
                    path_to_data = path.join(
                        path_to_sensor_mean, folder, json_name)
                    with open(path_to_data, 'r') as data:
                        daily_data_mean_raw = json.load(data)
                    data.close()

                    if 'aggregations' in daily_data_mean_raw:
                        buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                        try:
                            for dic in buckets:
                                semester['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                semester['Values'].append(dic['data']['value'])
                        except IndexError:
                            semester['Timestamps'].append(folder)
                            semester['Values'].append(nan)


                path_to_semester = path.join(path_to_timeframe, 'semester')
                if not path.exists(path_to_semester):
                    makedirs(path_to_semester)

                json_name = 'semester_' + \
                    list_dir_mean[len_list_mean-183] + \
                    '_to_' + list_dir_mean[-1] + '.json'
                path_to_dump = path.join(path_to_semester, json_name)
                with open(path_to_dump, 'w') as semester_json:
                    json.dump(semester, semester_json, indent=4)
                semester_json.close()


            # Create a year.json
            if(len_list_mean >= 365):
                for folder in list_dir_mean[len_list_mean-365:]:
                    json_name = folder + '_' + sensor + '.json'
                    path_to_data = path.join(
                        path_to_sensor_mean, folder, json_name)
                    with open(path_to_data, 'r') as data:
                        daily_data_mean_raw = json.load(data)
                    data.close()

                    if 'aggregations' in daily_data_mean_raw:
                        buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                        try:
                            for dic in buckets:
                                year['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                year['Values'].append(dic['data']['value'])
                        except IndexError:
                             year['Timestamps'].append(folder)
                             year['Values'].append(nan)


                path_to_year = path.join(path_to_timeframe, 'year')
                if not path.exists(path_to_year):
                    makedirs(path_to_year)

                json_name = 'year_' + \
                    list_dir_mean[len_list_mean-365] + \
                    '_to_' + list_dir_mean[-1] + '.json'
                path_to_dump = path.join(path_to_year, json_name)
                with open(path_to_dump, 'w') as year_json:
                    json.dump(year, year_json, indent=4)
                year_json.close()

    def __timeframe_nodes(self):
        for sensor in self.__sensors:
            # If needed, create the folders to save the json file
            path_to_timeframe = path.join(
                CUR_PATH, "data/timeframe/nodes", sensor)
            if not path.exists(path_to_timeframe):
                makedirs(path_to_timeframe)

            week_nodes = pandas.DataFrame()
            month_nodes = pandas.DataFrame()
            trimester_nodes = pandas.DataFrame()
            semester_nodes = pandas.DataFrame()
            year_nodes = pandas.DataFrame()

            path_to_sensor_nodes = path.join(PATH_TO_DATA_NODES, sensor)
            list_dir_nodes = [folder for folder in listdir(
                path_to_sensor_nodes) if not path.isfile(path.join(path_to_sensor_nodes, folder))]
            len_list_nodes = len(list_dir_nodes)

            # ------ Create a week.json ------
            if(len_list_nodes >= 7):
                day_nodes = pandas.DataFrame()
                for folder in list_dir_nodes[len_list_nodes-7:]:
                    path_to_folder = path.join(path_to_sensor_nodes, folder)
                    json_list = [j for j in listdir(path_to_folder)]

                    path_to_node_1 = path.join(path_to_folder, json_list[0])
                    with open(path_to_node_1, 'r') as data_node_1:
                        data_nodes_1_raw = json.load(data_node_1)
                    data_node_1.close()
                    if 'aggregations' in data_nodes_1_raw:
                        buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                        dict_node = {'Timestamps': [], self.__nodes[0]: []}
                        try:
                            for dic in buckets:
                                dict_node['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                dict_node[self.__nodes[0]].append(dic['data']['value'])
                        except IndexError:
                            dict_node['Timestamps'].append(folder)
                            dict_node[self.__nodes[0]].append(nan)
                        day_nodes = pandas.DataFrame(dict_node)

                        for node in self.__nodes[1:]:
                            path_to_node = path.join(
                                path_to_folder, json_list[self.__nodes.index(node)])

                            with open(path_to_node) as node_json:
                                data_nodes_raw = json.load(node_json)
                            node_json.close()

                            buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                            sr = pandas.Series([], name=node, dtype=float)
                            for dic in buckets:
                                sr.loc[buckets.index(dic)] = dic['data']['value']

                            day_nodes.insert(loc=len(day_nodes.columns),
                                             column=sr.name, value=sr)

                week_nodes = pandas.concat([week_nodes, day_nodes], ignore_index=True)

                path_to_week = path.join(path_to_timeframe, 'week')
                if not path.exists(path_to_week):
                    makedirs(path_to_week)

                json_name = 'nodes_week_' + \
                    list_dir_nodes[len_list_nodes-7] + \
                    '_to_' + list_dir_nodes[-1] + '.json'
                path_to_dump = path.join(path_to_week, json_name)

                week_nodes.to_json(path_to_dump, orient='columns')

            # ------ Create a month.json ------
            if(len_list_nodes >= 31):
                day_nodes = pandas.DataFrame()
                for folder in list_dir_nodes[len_list_nodes-31:len_list_nodes-7]:
                    path_to_folder = path.join(path_to_sensor_nodes, folder)
                    json_list = [j for j in listdir(path_to_folder)]

                    path_to_node_1 = path.join(path_to_folder, json_list[0])
                    with open(path_to_node_1, 'r') as data_node_1:
                        data_nodes_1_raw = json.load(data_node_1)
                    data_node_1.close()
                    if 'aggregations' in data_nodes_1_raw:
                        buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                        dict_node = {'Timestamps': [], self.__nodes[0]: []}
                        try:
                            for dic in buckets:
                                dict_node['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                dict_node[self.__nodes[0]].append(dic['data']['value'])
                        except IndexError:
                            dict_node['Timestamps'].append(folder)
                            dict_node[self.__nodes[0]].append(nan)
                        day_nodes = pandas.DataFrame(dict_node)

                        for node in self.__nodes[1:]:
                            path_to_node = path.join(
                                path_to_folder, json_list[self.__nodes.index(node)])

                            with open(path_to_node) as node_json:
                                data_nodes_raw = json.load(node_json)
                            node_json.close()

                            buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                            sr = pandas.Series([], name=node, dtype=float)
                            for dic in buckets:
                                sr.loc[buckets.index(dic)] = dic['data']['value']

                            day_nodes.insert(loc=len(day_nodes.columns),
                                             column=sr.name, value=sr)

                    month_nodes = pandas.concat([month_nodes, day_nodes], ignore_index=True)

                month_nodes = pandas.concat([week_nodes, month_nodes], ignore_index=True)
                path_to_month = path.join(path_to_timeframe, 'month')
                if not path.exists(path_to_month):
                    makedirs(path_to_month)

                json_name = 'nodes_month_' + \
                    list_dir_nodes[len_list_nodes-31] + \
                    '_to_' + list_dir_nodes[-1] + '.json'
                path_to_dump = path.join(path_to_month, json_name)

                month_nodes.to_json(path_to_dump, orient='columns')

            # ------ Create a trimester.json ------
            if(len_list_nodes >= 92):
                day_nodes = pandas.DataFrame()
                for folder in list_dir_nodes[len_list_nodes-92:len_list_nodes-31]:
                    path_to_folder = path.join(path_to_sensor_nodes, folder)
                    json_list = [j for j in listdir(path_to_folder)]

                    path_to_node_1 = path.join(path_to_folder, json_list[0])
                    with open(path_to_node_1, 'r') as data_node_1:
                        data_nodes_1_raw = json.load(data_node_1)
                    data_node_1.close()
                    if 'aggregations' in data_nodes_1_raw:
                        buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                        dict_node = {'Timestamps': [], self.__nodes[0]: []}
                        try:
                            for dic in buckets:
                                dict_node['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                dict_node[self.__nodes[0]].append(dic['data']['value'])
                        except IndexError:
                            dict_node['Timestamps'].append(folder)
                            dict_node[self.__nodes[0]].append(nan)
                        day_nodes = pandas.DataFrame(dict_node)

                        for node in self.__nodes[1:]:
                            path_to_node = path.join(
                                path_to_folder, json_list[self.__nodes.index(node)])

                            with open(path_to_node) as node_json:
                                data_nodes_raw = json.load(node_json)
                            node_json.close()

                            buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                            sr = pandas.Series([], name=node, dtype=float)
                            for dic in buckets:
                                sr.loc[buckets.index(dic)] = dic['data']['value']

                            day_nodes.insert(loc=len(day_nodes.columns),
                                             column=sr.name, value=sr)

                    trimester_nodes = pandas.concat([trimester_nodes, day_nodes], ignore_index=True)

                trimester_nodes = pandas.concat([month_nodes, trimester_nodes], ignore_index=True)
                path_to_trimester = path.join(path_to_timeframe, 'trimester')
                if not path.exists(path_to_trimester):
                    makedirs(path_to_trimester)

                json_name = 'nodes_trimester_' + \
                    list_dir_nodes[len_list_nodes-92] + \
                    '_to_' + list_dir_nodes[-1] + '.json'
                path_to_dump = path.join(path_to_trimester, json_name)

                trimester_nodes.to_json(path_to_dump, orient='columns')

            # ------ Create a semester.json ------
            if(len_list_nodes >= 183):
                day_nodes = pandas.DataFrame()
                for folder in list_dir_nodes[len_list_nodes-183:len_list_nodes-92]:
                    path_to_folder = path.join(path_to_sensor_nodes, folder)
                    json_list = [j for j in listdir(path_to_folder)]

                    path_to_node_1 = path.join(path_to_folder, json_list[0])
                    with open(path_to_node_1, 'r') as data_node_1:
                        data_nodes_1_raw = json.load(data_node_1)
                    data_node_1.close()
                    if 'aggregations' in data_nodes_1_raw:
                        buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                        dict_node = {'Timestamps': [], self.__nodes[0]: []}
                        try:
                            for dic in buckets:
                                dict_node['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                dict_node[self.__nodes[0]].append(dic['data']['value'])
                        except IndexError:
                            dict_node['Timestamps'].append(folder)
                            dict_node[self.__nodes[0]].append(nan)
                        day_nodes = pandas.DataFrame(dict_node)

                        for node in self.__nodes[1:]:
                            path_to_node = path.join(
                                path_to_folder, json_list[self.__nodes.index(node)])

                            with open(path_to_node) as node_json:
                                data_nodes_raw = json.load(node_json)
                            node_json.close()

                            buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                            sr = pandas.Series([], name=node, dtype=float)
                            for dic in buckets:
                                sr.loc[buckets.index(dic)] = dic['data']['value']

                            day_nodes.insert(loc=len(day_nodes.columns),
                                             column=sr.name, value=sr)

                    semester_nodes = pandas.concat([semester_nodes, day_nodes], ignore_index=True)

                semester_nodes = pandas.concat([trimester_nodes, semester_nodes], ignore_index=True)
                path_to_semester = path.join(path_to_timeframe, 'semester')
                if not path.exists(path_to_semester):
                    makedirs(path_to_semester)

                json_name = 'nodes_semester_' + \
                    list_dir_nodes[len_list_nodes-183] + \
                    '_to_' + list_dir_nodes[-1] + '.json'
                path_to_dump = path.join(path_to_semester, json_name)

                semester_nodes.to_json(path_to_dump, orient='columns')

            # ------ Create a year.json ------
            if(len_list_nodes >= 365):
                day_nodes = pandas.DataFrame()
                for folder in list_dir_nodes[len_list_nodes-365:len_list_nodes-183]:
                    path_to_folder = path.join(path_to_sensor_nodes, folder)
                    json_list = [j for j in listdir(path_to_folder)]

                    path_to_node_1 = path.join(path_to_folder, json_list[0])
                    with open(path_to_node_1, 'r') as data_node_1:
                        data_nodes_1_raw = json.load(data_node_1)
                    data_node_1.close()
                    if 'aggregations' in data_nodes_1_raw:
                        buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                        dict_node = {'Timestamps': [], self.__nodes[0]: []}
                        try:
                            for dic in buckets:
                                dict_node['Timestamps'].append(
                                    dic['timestamps'].get('value_as_string'))
                                dict_node[self.__nodes[0]].append(dic['data']['value'])
                        except IndexError:
                            dict_node['Timestamps'].append(folder)
                            dict_node[self.__nodes[0]].append(nan)
                        day_nodes = pandas.DataFrame(dict_node)

                        for node in self.__nodes[1:]:
                            path_to_node = path.join(
                                path_to_folder, json_list[self.__nodes.index(node)])

                            with open(path_to_node) as node_json:
                                data_nodes_raw = json.load(node_json)
                            node_json.close()

                            buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                            sr = pandas.Series([], name=node, dtype=float)
                            for dic in buckets:
                                sr.loc[buckets.index(dic)] = dic['data']['value']

                            day_nodes.insert(loc=len(day_nodes.columns),
                                             column=sr.name, value=sr)

                    year_nodes = pandas.concat([year_nodes, day_nodes], ignore_index=True)

                year_nodes = pandas.concat([semester_nodes, year_nodes], ignore_index=True)
                path_to_year = path.join(path_to_timeframe, 'year')
                if not path.exists(path_to_year):
                    makedirs(path_to_year)

                json_name = 'nodes_year_' + \
                    list_dir_nodes[len_list_nodes-365] + \
                    '_to_' + list_dir_nodes[-1] + '.json'
                path_to_dump = path.join(path_to_year, json_name)

                year_nodes.to_json(path_to_dump, orient='columns')



if __name__ == '__main__':
    ha = Harvest()
    ha.fetch()
