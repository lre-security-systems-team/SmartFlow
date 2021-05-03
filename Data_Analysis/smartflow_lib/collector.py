# -*- coding:utf-8 -*-


import json
from os import path, listdir
from re import search

import sys,time
from numpy import nan
import pandas
import pathlib
from datetime import datetime, date, timedelta
import re
import findspark
findspark.init()
import pyspark_cassandra
import pyspark
from pyspark import *
from pyspark.sql import *
from pyspark.sql.functions import *
import pyspark.sql.functions as F
from cassandra.cluster import Cluster
from pyspark.sql.types import TimestampType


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

# Set the path to the configuration file
# and load it in a dictionary
PATH_TO_CONFIG = path.join(CUR_PATH, "../config.json")
with open(PATH_TO_CONFIG, 'r') as config_file:
    conf_file = json.load(config_file)
config_file.close()

@udf
def f_minute(timestamp):
    x = datetime.fromtimestamp(timestamp/1000)
    x = datetime(year=x.year,month=x.month,day=x.day,hour=x.hour,minute=x.minute,second=0)
    y = datetime.timestamp(x)
    return y
@udf
def five_minute(timestamp):
    x = datetime.fromtimestamp(timestamp/1000)
    x = datetime(year=x.year,month=x.month,day=x.day,hour=x.hour,minute=(x.minute//5)*5,second=0)
    y = datetime.timestamp(x)
    return y

class Collector:
    """
    Class for retrieving data stored in JSON format on the Data Lake

    Parameters
    ----------
    sensor : String
        Defines which type of sensor is being analyzed
    """

    def __init__(self, sensor):
        """
        :rtype: smartflow.Collect
        :type sensor: str
        """
        # Defines which type of sensor is being analyzed
        self.__sensor = sensor
        # List every nodes used in the system
        self.__nodes = conf_file.get("NODES")

        # Dictionary containing the data used for analysis
        self.__data_dict = pandas.DataFrame()
        # Define the cassandra server address , localhost if none
        self.cluster = Cluster()
        # Define the cassandra keyspace
        self.__keyspace = conf_file.get("KEYSPACE")
        self.session= self.cluster.connect(self.__keyspace)
        #Initialise spark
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

    def collect_from_datalake(self, time, config_node=None):
        """
        Function to retrieve raw data saved in JSON format,
        isolate useful data for analysis and return them into a dictionary,
        or pandas.DataFrame if config_node == 'all'.

        Parameters
        ----------
        config_node : None, 'all' or String, Default=None
            Variable to select if we make a query on a specific node of the system,
            all the nodes or on the mean value of the system
            if not specified at initialisation of the class, takes the value None
            and a query for the whole system is made
            Else, if a node is specified, it will make a query for the node. If 'all' is input, take all the nodes.

            :type time: str
            :type config_node: str
        """

        if config_node is None:
            self.__get_meandata(time)
        elif config_node == 'all':
            self.__get_nodes(time)
        else:
            self.__get_nodedata(config_node)

        return self.__data_dict

    def select_yesterday_mean_by_minute(self):
        """
        Method to select and aggregate yesterday values as mean by minute
        """
        self.__data_dict = {'Timestamps':[],'Values':[]}
        yesterday = date.today() - timedelta(days=1)
        df=self.spark.sql('SELECT timestamps, value FROM \
                    history.' + self.__keyspace + '.' + self.__sensor + ' WHERE year = '
                    + str(yesterday.year) + ' and month = ' + str(yesterday.month) +
                    ' and day = ' + str(yesterday.day))
        #add a column by minute
        df2 = df.withColumn('minute',f_minute(df['timestamps']))
        onemin_df = df2.groupBy("minute").agg(mean("value").alias("mean")).collect()

        for elm in onemin_df:
            self.__data_dict['Values'].append(elm[1])
            self.__data_dict['Timestamps'].append(datetime.fromtimestamp(float(elm[0])))

#To set in the collector class
    def select_mean_by_five_minute(self,periode):
        """
        Method to select and aggregate values on a period as mean by minute

        Parameters
        ----------
        periode type str : to specify the period to display
        on the web application

        """
        start_time = time.time()
        self.__data_dict = {'Timestamps':[],'Values':[]}
        yesterday = date.today() - timedelta(days=1)
        today = datetime(year=datetime.today().year,month=datetime.today().month,day=datetime.today().day,
                                   hour=0,minute=0,second=0)
        if periode == 'year':
            start_date_ts= datetime.timestamp(today)*1000 - 31536000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif periode == 'semester':
            start_date_ts= datetime.timestamp(today)*1000 - 15552000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif periode == 'trimester':
            start_date_ts= datetime.timestamp(today)*1000 - 7776000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif periode == 'month':
           start_date_ts= datetime.timestamp(today)*1000 - 2592000000
           df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif periode == 'week':
            start_date_ts= datetime.timestamp(today)*1000 - 604800000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))

        else :
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE year = '
                        + str(yesterday.year) + ' and month = ' + str(yesterday.month) +
                        ' and day = ' + str(yesterday.day))


        # add a column to bucket by date at minute
        df2 = df.withColumn('minute',five_minute(df['timestamps']))
        # aggregate the data
        df2 = df2.groupBy("minute").agg(mean("value").alias("mean"))
        onemin_df = df2.sort("minute").collect()
        for elm in onemin_df:
            self.__data_dict['Values'].append(elm[1])
            self.__data_dict['Timestamps'].append(datetime.fromtimestamp(float(elm[0])))
        print ("--- %s seconds --- to select_mean" %((time.time() - start_time)/10))


    def select_mean_by_minute(self,periode):
        """
        Method to select and aggregate values on a period as mean by minute

        Parameters
        ----------
        periode type str : to specify the period to display
        on the web application

        """
        self.__data_dict = {'Timestamps':[],'Values':[]}
        yesterday = date.today() - timedelta(days=1)
        today = datetime(year=datetime.today().year,month=datetime.today().month,day=datetime.today().day,
                                   hour=0,minute=0,second=0)
        if periode == 'year':
            start_date_ts= datetime.timestamp(today)*1000 - 31536000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif periode == 'semester':
            start_date_ts= datetime.timestamp(today)*1000 - 15552000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif periode == 'trimester':
            start_date_ts= datetime.timestamp(today)*1000 - 7776000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif periode == 'month':
           start_date_ts= datetime.timestamp(today)*1000 - 2592000000
           df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif periode == 'week':
            start_date_ts= datetime.timestamp(today)*1000 - 604800000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))

        else :
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE year = '
                        + str(yesterday.year) + ' and month = ' + str(yesterday.month) +
                        ' and day = ' + str(yesterday.day))


        # add a column to bucket by date at minute
        df2 = df.withColumn('minute',f_minute(df['timestamps']))
        # aggregate the data
        df2 = df2.groupBy("minute").agg(mean("value").alias("mean"))
        onemin_df = df2.sort("minute").collect()
        for elm in onemin_df:
            self.__data_dict['Values'].append(elm[1])
            self.__data_dict['Timestamps'].append(datetime.fromtimestamp(float(elm[0])))
    def __get_meandata(self, time):
        """
        Method to retrieve data from one type of sensor over one day

        Parameters
        ----------
        time :
            Defines the time period over which the data is to be retrieved
        """
        self.select_mean_by_five_minute(time)
        """ #old
        path_to_mean_sensor = path.join(
            PATH_TO_DATA_MEAN_DIRECTORY, self.__sensor)

        path_to_timeframe = path.join(
            PATH_TO_TIMEFRAME_MEAN, self.__sensor, time)

        if time == 'day':  # If the specified time period is 'day'
            self.select_yesterday_mean_by_minute()
        else:  # If the specified time period is not 'day'
            # List of all the files in the directory for the time period
            # and select the most recent JSON file
            file_list = [f for f in listdir(path_to_timeframe)]
            last_timeframe = file_list[-1]

            # Creates the path for the JSON file and loads it in a dictionary
            path_to_json = path.join(path_to_timeframe, last_timeframe)
            with open(path_to_json, 'r') as data:
                self.__data_dict = json.load(data)
            data.close()
            """

    def __get_nodedata(self, config_node):
        """
        Method to retrieve sensor type data from a node over one day

        Parameters
        ----------
        config_node :
            Defines which node is to be retrieved
        """

        path_to_nodes_sensor = path.join(
            PATH_TO_DATA_MEAN_DIRECTORY, self.__sensor)
        # List of all the days in the Data Lake
        day_list = [f for f in listdir(path_to_nodes_sensor) if not path.isfile(
            path.join(path_to_nodes_sensor, f))]
        # List of all the nodes in the latest directory i.e. the last day
        day_json = [f for f in listdir(
            path.join(path_to_nodes_sensor, day_list[-1]))]

        # Create a query based on regular expressions
        request = '^(\w|-)*' + \
                  '(' + config_node[7:15] + config_node[17:-1] + '.json)$'

        # Search for the node in the directory and stops when it is found
        i = 0
        match = False
        while not match:
            if search(request, day_json[i]):
                match = True
                json_file = day_json[i]
            else:
                i += 1

        # Creates a path to the raw data for the day and loads it
        # in a dictionary
        path_to_json = path.join(path_to_nodes_sensor, day_list[-1], json_file)
        with open(path_to_json, 'r') as data:
            json_file = json.load(data)
        data.close()
        # Isolate the list of dictionaries
        # where the useful data are in the raw data dictionary
        buckets = json_file['aggregations']['sensor']['buckets']

        # Retrieves the timestamp and data for each dictionary
        self.__data_dict = {'Timestamps': [], 'Values': []}
        try:
            for dic in buckets:
                self.__data_dict['Timestamps'].append(
                    dic['timestamps'].get('value_as_string'))
                self.__data_dict['Values'].append(dic['data']['value'])
        except IndexError:  # except if the list is empty
            self.__data_dict['Timestamps'].append(day_list[-1])
            self.__data_dict['Values'].append(nan)

    def __get_nodes(self, time):
        """
        Method to retrieve sensor type data from all the nodes
        over a specified time period

        Parameters
        ----------
        time :
            Defines the time period over which the data is to be retrieved
        """
        self.__data_dict = {'Timestamps':[],'Values':[]}

        yesterday = date.today() - timedelta(days=1)
        today = datetime(year=datetime.today().year,month=datetime.today().month,day=datetime.today().day,
                                   hour=0,minute=0,second=0)
        if time == 'year':
            start_date_ts= datetime.timestamp(today)*1000 - 31536000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif time == 'semester':
            start_date_ts= datetime.timestamp(today)*1000 - 15552000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif time == 'trimester':
            start_date_ts= datetime.timestamp(today)*1000 - 7776000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif time == 'month':
           start_date_ts= datetime.timestamp(today)*1000 - 2592000000
           df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))
        elif time == 'week':
            start_date_ts= datetime.timestamp(today)*1000 - 604800000
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                        + str(start_date_ts))

        else :
            df=self.spark.sql('SELECT timestamps, value FROM \
                        history.' + self.__keyspace + '.' + self.__sensor + ' WHERE year = '
                        + str(yesterday.year) + ' and month = ' + str(yesterday.month) +
                        ' and day = ' + str(yesterday.day))
        node_df = df.collect()
        for elm in node_df:
            self.__data_dict['Values'].append(elm[1])
            self.__data_dict['Timestamps'].append(datetime.fromtimestamp(float(elm[0])/1000))
        self.__data_dict = pandas.DataFrame(self.__data_dict)
