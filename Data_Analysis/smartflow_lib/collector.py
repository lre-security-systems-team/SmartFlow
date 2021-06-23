# -*- coding:utf-8 -*-


import json
from os import path, listdir
from re import search

import sys,time
import time as ti
from numpy import nan
import pandas
import pathlib
from datetime import datetime, date, timedelta
import re
#import findspark
#findspark.init()
#import pyspark_cassandra
import pyspark
from pyspark import *
from pyspark.sql import *
from pyspark.sql.functions import *
import pyspark.sql.functions as F
from cassandra.cluster import Cluster
from pyspark.sql.types import TimestampType


# Set the path to the configuration file
# and load it in a dictionary
CUR_PATH = path.dirname(__file__)
PATH_TO_CONFIG = path.join(CUR_PATH, "../config.json")
with open(PATH_TO_CONFIG, 'r') as config_file:
    conf_file = json.load(config_file)
config_file.close()

@udf
def five_minute(timestamp):
    x = datetime.fromtimestamp(timestamp/1000)
    x = datetime(year=x.year,month=x.month,day=x.day,hour=x.hour,minute=(x.minute//5)*5,second=0)
    y = datetime.timestamp(x)
    return y

class Collector:
    """
    Class for retrieving data stored on cassandra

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
        self.__data_node = pandas.DataFrame()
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

#To set in the collector class
    def collect_from_datalake(self, time, config_node=None):
        """
        Metho to select data node and
        to select and aggregate values on a period as mean by five minute

        Parameters
        ----------
        time type str : to specify the period to display on the web application
        config_node type str : to specifiy if all or which single node
        """
        start_time = ti.time()
        self.__data_node = {'Timestamps':[],'Values':[]}
        self.__data_dict = {'Timestamps':[],'Values':[]}
        string_sensor = ''
        if config_node != None :
            string_sensor = ' AND sensor_key = '+ str(config_node)

        yesterday = date.today() - timedelta(days=1)
        today = datetime(year=datetime.today().year,month=datetime.today().month,day=datetime.today().day,
                                       hour=0,minute=0,second=0)
        if time == 'year':
            start_date_ts= datetime.timestamp(today)*1000 - 31536000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                            history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                            + str(start_date_ts) + string_sensor)
        elif time == 'semester':
            start_date_ts= datetime.timestamp(today)*1000 - 15552000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                            history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                            + str(start_date_ts) + string_sensor)
        elif time == 'trimester':
            start_date_ts= datetime.timestamp(today)*1000 - 7776000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                            history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                            + str(start_date_ts) + string_sensor)
        elif time == 'month':
            start_date_ts= datetime.timestamp(today)*1000 - 2592000000
            df=self.spark.sql('SELECT timestamps, value FROM \
                            history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                            + str(start_date_ts) + string_sensor)
        elif time == 'week':
            start_date_ts= datetime.timestamp(today)*1000 - 604800000
            df=self.spark.sql('SELECT timestamps, value FROM \
                            history.' + self.__keyspace + '.' + self.__sensor + ' WHERE timestamps >= '
                            + str(start_date_ts) + string_sensor)

        else :
            df=self.spark.sql('SELECT timestamps, value FROM \
                            history.' + self.__keyspace + '.' + self.__sensor + ' WHERE year = '
                            + str(yesterday.year) + ' and month = ' + str(yesterday.month) +
                            ' and day = ' + str(yesterday.day) + string_sensor)

        # Fill dictionary with node data
        node_df = df.collect()
        for elm in node_df:
            if (self.__sensor != 'humidity' or
             (elm[1] > 1.5 and elm[1] < 98.5  )):
                self.__data_node['Values'].append(elm[1])
                self.__data_node['Timestamps'].append(datetime.fromtimestamp(float(elm[0])/1000))


        # add a column to bucket by date at minute
        if (self.__sensor == 'humidity'):
            df = df.filter(col('value') > 1.5)
            df = df.filter(col('value') < 98.5)

        df2 = df.withColumn('minute',five_minute(df['timestamps']))

        # aggregate the data
        df2 = df2.groupBy("minute").agg(mean("value").alias("mean"))
        onemin_df = df2.sort("minute").collect()

        # Fill dictionary with mean
        for elm in onemin_df:
            self.__data_dict['Values'].append(elm[1])
            self.__data_dict['Timestamps'].append(datetime.fromtimestamp(float(elm[0])))
        print ("--- %s seconds --- to select_mean" %((ti.time() - start_time)/10))

        return self.__data_dict , self.__data_node
