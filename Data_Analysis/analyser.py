# -*- coding:utf-8 -*-

import smartflow_lib.projector as pr

import json
import pandas as pd
from numpy import nan
from re import search
from os import path, listdir, makedirs
from datetime import datetime, date, timedelta
import re
import findspark
findspark.init()
import pyspark_cassandra
import pyspark
from pyspark import *
from pyspark.sql import *
from pyspark.sql.functions import *
from py4j.protocol import Py4JJavaError
from cassandra.cluster import Cluster

# Set different useful paths
CUR_PATH = path.dirname(__file__)
PATH_TO_DATA_MEAN = path.join(CUR_PATH, '../data_collect/data/data_mean')
PATH_TO_DATA_NODES = path.join(CUR_PATH, '../data_collect/data/data_nodes')
PATH_TO_TIMEFRAME = path.join(CUR_PATH, '../data_collect/data/timeframe')

# Set the path to the configuration file
# and load it in a dictionary
PATH_TO_CONFIG = path.join(CUR_PATH, "config.json")
with open(PATH_TO_CONFIG, 'r') as config_file:
    conf_file = json.load(config_file)
config_file.close()


class Analyser:
    """
    Class used for data analysis.
    Has several functions for data processing

    Parameters
    ----------
    sensor : String
        Defines which type of sensor is being analyzed
    nodes : List or array-like
        List every nodes used in the system.
    timeframe : String
        Defines over which time period the analysis is performed
    workflow_collector : Collector object
        Object used to collect data from a Data Lake
    workflow_forest : Forest object
        Object used for isolation forest algorithms
    """

    def __init__(self, sensor, timeframe, workflow_collector, workflow_forest):
        """
        :rtype: Analyser
        :type sensor: str
        :type timeframe: str
        :type workflow_collector: smartflow.Collector
        :type workflow_forest: smartflow.Forest
        """
        # Defines which type of sensor is being analyzed
        self.sensor = sensor
        # List every nodes used in the system
        self.nodes = conf_file.get("NODES")
        # Defines over which time period the analysis is performed
        self.timeframe_str = timeframe
        # List every day used for the time period
        self.timeframe_list = []
        # Defines the opening time of the facility
        self.open_hour = conf_file.get("OPEN_HOUR")
        # Defines the closing time of the facility
        self.close_hour = conf_file.get("CLOSE_HOUR")

        # Dataframe containing the mean data of a sensor
        self.mean_data = pd.DataFrame({'Timestamps': [], 'Values': []})
        # Dataframe containing the data for each node of the system
        self.node_data = pd.DataFrame({'Timestamps': [], self.nodes[0]: []})
        for node in self.nodes[1:]:
            self.node_data[node] = []

        # Define the cassandra server address , localhost if none
        self.cluster = Cluster()
        # Define the cassandra keyspace
        self.__keyspace = conf_file.get("KEYSPACE")
        self.session= self.cluster.connect(self.__keyspace)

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

        # Function used to set the timeframe_list variable
        self.__set_timeframe()

        # Object used to collect data from a Data Lake
        self.col = workflow_collector
        # Object used for isolation forest algorithms
        self.iso = workflow_forest

        # Function used to set mean_data and node_data
        self.__update_DataFrames()

        # Variables for anomaly detections
        self.nodes_anomaly = pd.DataFrame()
        self.rules_anomaly = pd.DataFrame()
        self.forest_anomaly = pd.DataFrame()


    # ------------------------------ Display function ------------------------------

    def display_chart(self, sensor):
        """
        Graphs the data evolution and rule anomalies
        over the given time period.
        Returns an image/png displayable on a Flask app
        """
        # Coordinates for sensor data
        x = self.mean_data['Timestamps'].dropna()
        y = self.mean_data['Values'].dropna()

        # Coordinates for anomalies
        x_anomaly = self.rules_anomaly['Timestamps']
        y_anomaly = self.rules_anomaly['Values']

        # Instancing the projector class used for data display
        proj = pr.Projector(x, y, x_anomaly, y_anomaly,
                            sensor, self.timeframe_list)
        picture = proj._displayAnalyses()

        return picture

    # ------------------------------ Analysis functions ------------------------------

    def verify_nodes(self):
        """
        Counts the missing data on each node of the system
        """
        # Create a dictionary to hold the anomalies
        anomaly_dict = {'nodes': [], 'nb of anomalies': []}
        # For each node of the system, sums each row where there is no data
        for node in self.node_data.columns:
            anomaly_dict['nodes'].append(node)
            anomaly_dict['nb of anomalies'].append(
                self.node_data[node].isna().sum())

        # Convert the dictionary into Dataframe
        # and keep only the nodes with missing data
        self.nodes_anomaly = pd.DataFrame(anomaly_dict)
        self.nodes_anomaly = self.nodes_anomaly.loc[self.nodes_anomaly['nb of anomalies'] != 0]

        # ---------- SAVE THE RESULTS FOR NODES ANALYSIS ----------

        # Create the path to save the dataframe
        # and create the directories if they do not exist yet
        path_to_nodes_anomaly = path.join(
            CUR_PATH, 'results', 'nodes_anomaly', self.sensor, self.timeframe_str)
        if not path.exists(path_to_nodes_anomaly):
            makedirs(path_to_nodes_anomaly)

        # Save the dataframe into JSON file
        json_name = 'nodes_anomaly.json'
        self.nodes_anomaly.to_json(path_or_buf=path.join(
            path_to_nodes_anomaly, json_name), orient='columns')

    def verify_rules(self):
        """
        Analyzes the dataframe and checks if any data does not comply
        with the established rules.
        """
        # Defines the opening and closing time of the facility
        # Convert the hours from str type to datetime object
        open_time = datetime.strptime(self.open_hour, '%H:%M').time()
        close_time = datetime.strptime(self.close_hour, '%H:%M').time()

        # Clone the mean_data dataframe to analyse it without causing change to it
        self.rules_anomaly = self.mean_data.dropna()
        # Create a new column 'anomaly'
        # where each row is either -1 in case of an anomaly
        # or 1 if there is no anomaly
        if self.sensor == 'temperature':
            # There is an anomaly if the temperature sensor is over 30 or under 10
            self.rules_anomaly['anomaly'] = self.rules_anomaly['Values'].apply(
                lambda x: -1 if (x > 30 or x < 10) else 1)
        elif self.sensor == 'humidity':
            # There is an anomaly if the humidity sensor is over 40 or under 20
            self.rules_anomaly['anomaly'] = self.rules_anomaly['Values'].apply(
                lambda x: -1 if (x > 40 or x < 20) else 1)
        elif self.sensor == 'light':
            # There is an anomaly if the light sensor is over 100
            # when we're out of the facility's opening hours
            try:
                self.rules_anomaly['anomaly'] = self.rules_anomaly['Timestamps'].apply(
                    lambda x: -1 if ((datetime.strptime(str(x)[11:19], '%H:%M:%S').time() < open_time or datetime.strptime(
                        str(x)[11:19], '%H:%M:%S').time() > close_time) and self.rules_anomaly['Values'].loc[
                                         self.rules_anomaly[
                                             self.rules_anomaly['Timestamps'] == x].index].item() > 100) else 1)
            except ValueError:
                self.rules_anomaly['anomaly'] = self.rules_anomaly['Timestamps'].apply(
                    lambda x: 1)
        elif self.sensor == 'pir':
            # There is an anomaly if the presence sensor is over 0.0001
            # when we're out of the facility's opening hours
            try:
                self.rules_anomaly['anomaly'] = self.rules_anomaly['Timestamps'].apply(
                    lambda x: -1 if ((datetime.strptime(str(x)[11:19], '%H:%M:%S').time() < open_time or datetime.strptime(
                        str(x)[11:19], '%H:%M:%S').time() > close_time) and self.rules_anomaly['Values'].loc[
                                         self.rules_anomaly[
                                             self.rules_anomaly['Timestamps'] == x].index].item() > 0.0001) else 1)
            except ValueError:
                self.rules_anomaly['anomaly'] = self.rules_anomaly['Timestamps'].apply(
                    lambda x: 1)
        else:  # self.sensor == 'sound'
            # There is an anomaly if the sound sensor is over 25
            self.rules_anomaly['anomaly'] = self.rules_anomaly['Values'].apply(
                lambda x: -1 if x >= 25 else 1)

        # Keep only the data considered as anomalies
        self.rules_anomaly = self.rules_anomaly.loc[self.rules_anomaly['anomaly'] == -1]
        # Getting rid of the columns 'anomaly which is no longer useful
        self.rules_anomaly = self.rules_anomaly.drop(columns='anomaly')

        # ---------- SAVE THE RESULTS FOR RULES ANALYSIS ----------

        # Create the path to save the dataframe
        # and create the directories if they do not exist yet
        path_to_rules_anomaly = path.join(
            CUR_PATH, 'results', 'rules_anomaly', self.sensor, self.timeframe_str)
        if not path.exists(path_to_rules_anomaly):
            makedirs(path_to_rules_anomaly)

        # Save the dataframe into JSON file
        json_name = 'rules_anomaly.json'
        self.rules_anomaly.to_json(path_or_buf=path.join(
            path_to_rules_anomaly, json_name), orient='columns')

    def isolation_forest(self):
        """
        Use an Isolation Forest algorithm to detect outliers in the dataset
        """
        # Use the function iso_mean from the class Forest
        self.forest_anomaly = self.iso.iso_mean(self.mean_data.dropna())

        # ---------- SAVE THE RESULTS FOR ISOLATION FOREST ----------

        # Create the path to save the dataframe
        # and create the directories if they do not exist yet
        path_to_forest_anomaly = path.join(
            CUR_PATH, 'results', 'isolation_forest', self.sensor, self.timeframe_str)
        if not path.exists(path_to_forest_anomaly):
            makedirs(path_to_forest_anomaly)

        # Save the dataframe into JSON file
        json_name = 'isolation_forest_mean.json'
        self.forest_anomaly.to_json(path_or_buf=path.join(
            path_to_forest_anomaly, json_name), orient='columns')

    # ------------------------------ Setters ------------------------------

    def __set_timeframe(self):
        """
        Create a list with every day needed for the studied time period
        """
        tmsp=self.spark.sql('SELECT info_timestamp FROM history.'
                + self.__keyspace +'.information WHERE part = 1 AND id_info = 1').collect()

        end_date = date.fromtimestamp(tmsp[0][0])

        # Initializes the iterator with the oldest day of the time period.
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

        # Iterate until the list has all the days of the desired period.
        timeframe.append(str(day_iterator))
        while day_iterator != end_date:
            day_iterator += timedelta(days=1)
            timeframe.append(str(day_iterator))

        self.timeframe_list = timeframe

    def __update_DataFrames(self):
        """
        Provides dataframe mean_data and nodes_data with data for the desired time period

        See also
        ----------
        Collector : Class to retrieve data from the Data Lake
            located in smartflow_lib/collector.py
        """

        if self.timeframe_str == "day":
            # Retrieve the needed data with Collector object
            my_dict = self.col.collect_from_datalake(time=self.timeframe_str)
            self.mean_data = pd.DataFrame(my_dict)

            # Same operation for the nodes
            self.node_data = self.col.collect_from_datalake(
                time=self.timeframe_str, config_node='all')

        elif self.timeframe_str == "week":
            # Retrieve the needed data with Collector object
            my_dict = self.col.collect_from_datalake(time=self.timeframe_str)
            self.mean_data = pd.DataFrame(my_dict)

            # Same operation for the nodes
            self.node_data = self.col.collect_from_datalake(
                time=self.timeframe_str, config_node='all')

        elif self.timeframe_str == "month":
            # Retrieve the needed data with Collector object
            my_dict = self.col.collect_from_datalake(time=self.timeframe_str)
            self.mean_data = pd.DataFrame(my_dict)

            # Same operation for the nodes
            self.node_data = self.col.collect_from_datalake(
                time=self.timeframe_str, config_node='all')

        elif self.timeframe_str == "trimester":
            # Retrieve the needed data with Collector object
            my_dict = self.col.collect_from_datalake(time=self.timeframe_str)
            self.mean_data = pd.DataFrame(my_dict)

            # Same operation for the nodes
            self.node_data = self.col.collect_from_datalake(
                time=self.timeframe_str, config_node='all')

        elif self.timeframe_str == "semester":
            # Retrieve the needed data with Collector object
            my_dict = self.col.collect_from_datalake(time=self.timeframe_str)
            self.mean_data = pd.DataFrame(my_dict)

            # Same operation for the nodes
            self.node_data = self.col.collect_from_datalake(
                time=self.timeframe_str, config_node='all')

        elif self.timeframe_str == "year":
            # Retrieve the needed data with Collector object
            my_dict = self.col.collect_from_datalake(time=self.timeframe_str)
            self.mean_data = pd.DataFrame(my_dict)

            # Same operation for the nodes
            self.node_data = self.col.collect_from_datalake(
                time=self.timeframe_str, config_node='all')
