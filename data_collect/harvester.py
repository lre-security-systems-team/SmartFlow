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
# Set the path to the configuration file
# and load it in a dictionary
with open(PATH_TO_CONFIG, 'r') as config_file:
    config = json.load(config_file)
config_file.close()

# ------ METHODS TO ADD DATA TO CASSANDRA FROM JSON FORMAT -------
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


                    # Create the json file to save the daily data of a sensor type
                    json_name = gte[:10] + '_' + str(sensor) + '.json'

                    for node in self.__nodes:
                        raw_node = es.search(
                            index="ibat-*", body=self.__fetch_nodes(sensor, node, gte, lte), size=0)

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

    def __day_check(self):
        """
        check if the data are up-to-date
        opens the file date.json to check the last time the connection was made
        if yesterday's date == last_fetch's date:
            return True
        else:
            return False
        """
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
        if self.last_day == self.today :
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

if __name__ == '__main__':
    ha = Harvest()
    ha.fetch()
