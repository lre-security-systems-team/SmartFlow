# -*- coding:utf-8 -*-

""" Extract iBat sensors data from Elasticsearch indices """

import json
import urllib3
from numpy import nan
from pandas import DataFrame, Series, concat
from os import path, makedirs, listdir
from datetime import date, timedelta
from elasticsearch import Elasticsearch

# Set different useful paths
CUR_PATH = path.dirname(__file__)
PATH_TO_CLUSTER_INFO = path.join(CUR_PATH, "data/cluster_info.json")
PATH_TO_DATA_MEAN = path.join(CUR_PATH, "data/data_mean")
PATH_TO_DATA_NODES = path.join(CUR_PATH, "data/data_nodes")

# Set the path to the configuration file
# and load it in a dictionary
PATH_TO_CONFIG = path.join(CUR_PATH, "../Data_Analysis/config.json")
with open(PATH_TO_CONFIG, 'r') as config_file:
    config = json.load(config_file)
config_file.close()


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

    # ------------------------------ GETTERS FOR TIME-RELATED VARIABLES ------------------------------

    @property
    def today(self):
        return self.__today

    @property
    def yesterday(self):
        return self.__yesterday

    @property
    def last_day(self):
        return self.__last_day

    # ------------------------------ SETTERS FOR TIME-RELATED VARIABLES ------------------------------
    @last_day.setter
    def last_day(self, last_date):
        self.__last_day = last_date

    # ------------------------------ METHODS TO RETRIEVE DATA FROM THE SERVER AND SAVE THEM IN .JSON ------------------------------
    def fetch(self):
        """
        Method to connect to the data server, retrieve data from Elasticsearch indices
        and save them in JSON format
        """

        # Checks if the Data Lake is up-to-date
        # if not, collect all the needed data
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
                # Save the cluster information into JSON file
                with open(PATH_TO_CLUSTER_INFO, 'w') as info_json:
                    json.dump(es.info(), info_json, indent=4)
                info_json.close()

            except Exception as ex:
                print("Error while connecting to {}".format(self.__server))
                # If there is an error while connecting,
                # save the error information into JSON file
                with open(PATH_TO_CLUSTER_INFO, 'w') as info_json:
                    json.dump(str(ex), info_json, indent=4)
                info_json.close()

            # Retrieve the date matrix used to define
            # the start date and end date for retrieving data
            date_matrix = self.__get_date_matrix()

            # Browse the list of days when the data must be retrieved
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

                    # Search request to retrieve the value of a sensor type on each node of the system
                    for node in self.__nodes:
                        raw_node = es.search(
                            index="ibat-*", body=self.__fetch_nodes(sensor, node, gte, lte), size=0)

                        # If needed, create the folders to save the json file
                        path_to_node_directory = path.join(
                            CUR_PATH, "data/data_nodes", sensor, gte[:10])
                        if not path.exists(path_to_node_directory):
                            makedirs(path_to_node_directory)

                        # Create the json file to save the daily data of a sensor type
                        # of a specific node
                        if self.__nodes.index(node) < 9:
                            # Change the name for the nodes zigduino1 to zigduino9
                            # to zigduino01 ... zigduino09 in order to be able
                            # to rank them in ascending numerical order
                            json_name = gte[:10] + "_" + str(sensor) + '_' + str(
                                node[7:15]) + '0' + str(node[17:-1]) + '.json'
                        else:
                            json_name = gte[:10] + "_" + str(sensor) + '_' + str(
                                node[7:15]) + str(node[17:-1]) + '.json'

                        # Create the json file to save the daily data
                        # of a node for a sensor type
                        path_to_json = path.join(
                            path_to_node_directory, json_name)
                        with open(path_to_json, 'w') as node_json:
                            json.dump(raw_node, node_json, indent=4)
                        node_json.close()

            # Methods to create json files for specific time periods like weeks or months
            self.__timeframe_mean()
            self.__timeframe_nodes()

    def __day_check(self):
        """
        Checks if the data are up-to-date.
        Checks the date of the last day in the list of days stored in the Data Lake, 
        and returns the bool True if the last date of the Data Lake is yesterday's date. 
        Returns False otherwise
        """
        # Create the path for the mean data of the first sensor in the list
        path_to_data_check = path.join(PATH_TO_DATA_MEAN, self.__sensors[0])

        # Creates a variable named 'last_fetch_date'
        # retrieving the date of the last day recorded on the Data Lake

        # If there is no Data Lake or if it is empty,
        # takes the the initialization value of self.last_day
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
        # Useful for tests and iterations later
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
        between the last time the data were retrieved and today.
        The date are in str type to be used on elasticsearch request

        Returns
        ----------
        pandas.DataFrame
        """
        # Initialise the list and an iterator with the date of the last connection to the server
        date_list = [str(self.last_day)]
        date_iterator = self.last_day

        # Fill the list with every day between the last connection and yesterday
        while date_iterator != self.yesterday:
            date_iterator += timedelta(days=1)
            date_list.append(str(date_iterator))

        # Create a dictionary with the start and end dates for data recovery
        # gte in ElasticSearch requests represent the data recovery start date
        # lte in ElasticSearch requests represent the data recovery end date
        dic = {"gte": [], 'lte': []}
        for i in range(len(date_list)):
            dic['gte'].append(date_list[i] + 'T00:00:00Z')
            dic['lte'].append(date_list[i] + 'T23:59:59Z')
        # Converts the dictionary in Dataframe and returns it
        date_matrix = DataFrame(dic)

        return date_matrix

    @staticmethod
    def __fetch_mean(sensor, gte, lte):
        """
        Defines the query to retrieve the mean data

        Parameters
        ----------
        sensor : String
            Defines which type of sensor is being retrieved
        gte : String
            Start date for the recovery
        lte : String
            End date for the recovery

        Returns
        ----------
        query_mean : Dict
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
        """
        Defines the query to retrieve the mean data

        Parameters
        ----------
        sensor : String
            Defines which type of sensor is being retrieved
        node : String
            Defines which node is being retrieved
        gte : String
            Start date for the recovery
        lte : String
            End date for the recovery

        Returns
        ----------
        query_node : Dict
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
        """
        Create JSON files for each sensor mean data for specific time periods :
            * Week
            * Month
            * Trimester
            * Semester
            * Year
        """
        for sensor in self.__sensors:
            # If needed, create the folders to save the json file
            path_to_timeframe = path.join(
                CUR_PATH, "data/timeframe/mean", sensor)
            if not path.exists(path_to_timeframe):
                makedirs(path_to_timeframe)

            # Create the path to the directory for mean data
            # and list every day in this directory
            path_to_sensor_mean = path.join(PATH_TO_DATA_MEAN, sensor)
            list_dir_mean = [folder for folder in listdir(
                path_to_sensor_mean) if not path.isfile(path.join(path_to_sensor_mean, folder))]
            # Variable associated with the size of the list of days
            len_list_mean = len(list_dir_mean)

            # Create a dictionary for each time period
            week = {'Timestamps': [], 'Values': []}
            month = {'Timestamps': [], 'Values': []}
            trimester = {'Timestamps': [], 'Values': []}
            semester = {'Timestamps': [], 'Values': []}
            year = {'Timestamps': [], 'Values': []}

            # -------------------- Create a week.json --------------------
            # Takes the last 7 days
            for folder in list_dir_mean[len_list_mean-7:]:
                # Open the JSON file containing the data
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        week['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        week['Values'].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    week['Timestamps'].append(folder)
                    week['Values'].append(nan)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_week = path.join(path_to_timeframe, 'week')
            if not path.exists(path_to_week):
                makedirs(path_to_week)

            # Creates the name of the file and saves it
            json_name = 'week_' + \
                list_dir_mean[len_list_mean-7] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_week, json_name)

            with open(path_to_dump, 'w') as week_json:
                json.dump(week, week_json, indent=4)
            week_json.close()

            # -------------------- Create a month.json --------------------
            # Takes the last 31 days
            for folder in list_dir_mean[len_list_mean-31:]:
                # Open the JSON file containing the data
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        month['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        month['Values'].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    month['Timestamps'].append(folder)
                    month['Values'].append(nan)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_month = path.join(path_to_timeframe, 'month')
            if not path.exists(path_to_month):
                makedirs(path_to_month)

            # Creates the name of the file and saves it
            json_name = 'month_' + \
                list_dir_mean[len_list_mean-31] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_month, json_name)

            with open(path_to_dump, 'w') as month_json:
                json.dump(month, month_json, indent=4)
            month_json.close()

            # -------------------- Create a trimester.json --------------------
            # Takes the last 92 days
            for folder in list_dir_mean[len_list_mean-92:]:
                # Open the JSON file containing the data
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        trimester['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        trimester['Values'].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    trimester['Timestamps'].append(folder)
                    trimester['Values'].append(nan)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_trimester = path.join(path_to_timeframe, 'trimester')
            if not path.exists(path_to_trimester):
                makedirs(path_to_trimester)

            # Creates the name of the file and saves it
            json_name = 'trimester_' + \
                list_dir_mean[len_list_mean-92] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_trimester, json_name)

            with open(path_to_dump, 'w') as trimester_json:
                json.dump(trimester, trimester_json, indent=4)
            trimester_json.close()

            # -------------------- Create a semester.json --------------------
            # Takes the last 183 days
            for folder in list_dir_mean[len_list_mean-183:]:
                # Open the JSON file containing the data
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        semester['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        semester['Values'].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    semester['Timestamps'].append(folder)
                    semester['Values'].append(nan)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_semester = path.join(path_to_timeframe, 'semester')
            if not path.exists(path_to_semester):
                makedirs(path_to_semester)

            # Creates the name of the file and saves it
            json_name = 'semester_' + \
                list_dir_mean[len_list_mean-183] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_semester, json_name)

            with open(path_to_dump, 'w') as semester_json:
                json.dump(semester, semester_json, indent=4)
            semester_json.close()

            # -------------------- Create a year.json --------------------
            # Takes the last 365 days
            for folder in list_dir_mean[len_list_mean-365:]:
                # Open the JSON file containing the data
                json_name = folder + '_' + sensor + '.json'
                path_to_data = path.join(
                    path_to_sensor_mean, folder, json_name)
                with open(path_to_data, 'r') as data:
                    daily_data_mean_raw = json.load(data)
                data.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = daily_data_mean_raw['aggregations']['sensor']['buckets']
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        year['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        year['Values'].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    year['Timestamps'].append(folder)
                    year['Values'].append(nan)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_year = path.join(path_to_timeframe, 'year')
            if not path.exists(path_to_year):
                makedirs(path_to_year)

            # Creates the name of the file and saves it
            json_name = 'year_' + \
                list_dir_mean[len_list_mean-365] + \
                '_to_' + list_dir_mean[-1] + '.json'
            path_to_dump = path.join(path_to_year, json_name)

            with open(path_to_dump, 'w') as year_json:
                json.dump(year, year_json, indent=4)
            year_json.close()

    def __timeframe_nodes(self):
        """
        Create JSON files for each sensor nodes data for specific time periods :
            * Week
            * Month
            * Trimester
            * Semester
            * Year
        """
        for sensor in self.__sensors:
            # If needed, create the folders to save the json file
            path_to_timeframe = path.join(
                CUR_PATH, "data/timeframe/nodes", sensor)
            if not path.exists(path_to_timeframe):
                makedirs(path_to_timeframe)

            # Creates a Dataframe for each time period
            week_nodes = DataFrame()
            month_nodes = DataFrame()
            trimester_nodes = DataFrame()
            semester_nodes = DataFrame()
            year_nodes = DataFrame()

            # Create the path to the directory for nodes data
            # and list every day in this directory
            path_to_sensor_nodes = path.join(PATH_TO_DATA_NODES, sensor)
            list_dir_nodes = [folder for folder in listdir(
                path_to_sensor_nodes) if not path.isfile(path.join(path_to_sensor_nodes, folder))]
            # Variable associated with the size of the list of days
            len_list_nodes = len(list_dir_nodes)

            # -------------------- Create a week.json --------------------
            # Takes the last 7 days
            for folder in list_dir_nodes[len_list_nodes-7:]:
                # Create the path to the directory where the JSON files are
                # and list every JSON in the directory
                path_to_folder = path.join(path_to_sensor_nodes, folder)
                json_list = [j for j in listdir(path_to_folder)]

                # Creates a path to the raw data for the first node
                # and loads it in a dictionary
                path_to_node_1 = path.join(path_to_folder, json_list[0])
                with open(path_to_node_1, 'r') as data_node_1:
                    data_nodes_1_raw = json.load(data_node_1)
                data_node_1.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                dict_node = {'Timestamps': [], self.__nodes[0]: []}
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        dict_node['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        dict_node[self.__nodes[0]].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    dict_node['Timestamps'].append(folder)
                    dict_node[self.__nodes[0]].append(nan)
                # Convert the dictionary in pandas.Dataframe
                # for a better management of the addition of data
                day_nodes = DataFrame(dict_node)

                # Repeat the operation for the other nodes
                for node in self.__nodes[1:]:
                    path_to_node = path.join(
                        path_to_folder, json_list[self.__nodes.index(node)])

                    with open(path_to_node) as node_json:
                        data_nodes_raw = json.load(node_json)
                    node_json.close()

                    buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                    sr = Series([], name=node, dtype=float)
                    for dic in buckets:
                        sr.loc[buckets.index(dic)] = dic['data']['value']

                    # The daily data for each node are stored in pandas Series
                    # that can be added to the dataframe
                    # This operation is useful because if a node has less data due to an error,
                    # the insertion in the dataframe will fill the gaps with the value 'NaN'.
                    day_nodes.insert(loc=len(day_nodes.columns),
                                     column=sr.name, value=sr)

                # When the data for a day is retrieved,
                # it is concatenated into the Dataframe of the time period.
                week_nodes = concat([week_nodes, day_nodes], ignore_index=True)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_week = path.join(path_to_timeframe, 'week')
            if not path.exists(path_to_week):
                makedirs(path_to_week)

            # Creates the name of the file and convert the Dataframe into JSON file
            json_name = 'nodes_week_' + \
                list_dir_nodes[len_list_nodes-7] + \
                '_to_' + list_dir_nodes[-1] + '.json'
            path_to_dump = path.join(path_to_week, json_name)
            week_nodes.to_json(path_to_dump, orient='columns')

            # -------------------- Create a month.json --------------------
            # Creates a first time period between 31 days ago and 7 days ago
            # This first time period will be completed after
            for folder in list_dir_nodes[len_list_nodes-31:len_list_nodes-7]:
                # Create the path to the directory where the JSON files are
                # and list every JSON in the directory
                path_to_folder = path.join(path_to_sensor_nodes, folder)
                json_list = [j for j in listdir(path_to_folder)]

                # Creates a path to the raw data for the first node
                # and loads it in a dictionary
                path_to_node_1 = path.join(path_to_folder, json_list[0])
                with open(path_to_node_1, 'r') as data_node_1:
                    data_nodes_1_raw = json.load(data_node_1)
                data_node_1.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                dict_node = {'Timestamps': [], self.__nodes[0]: []}
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        dict_node['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        dict_node[self.__nodes[0]].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    dict_node['Timestamps'].append(folder)
                    dict_node[self.__nodes[0]].append(nan)
                # Convert the dictionary in pandas.Dataframe
                # for a better management of the addition of data
                day_nodes = DataFrame(dict_node)

                # Repeat the operation for the other nodes
                for node in self.__nodes[1:]:
                    path_to_node = path.join(
                        path_to_folder, json_list[self.__nodes.index(node)])

                    with open(path_to_node) as node_json:
                        data_nodes_raw = json.load(node_json)
                    node_json.close()

                    buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                    sr = Series([], name=node, dtype=float)
                    for dic in buckets:
                        sr.loc[buckets.index(dic)] = dic['data']['value']

                    # The daily data for each node are stored in pandas Series
                    # that can be added to the dataframe
                    # This operation is useful because if a node has less data due to an error,
                    # the insertion in the dataframe will fill the gaps with the value 'NaN'.
                    day_nodes.insert(loc=len(day_nodes.columns),
                                     column=sr.name, value=sr)

                # When the data for a day is retrieved,
                # it is concatenated into the Dataframe of the first time period.
                month_nodes = concat(
                    [month_nodes, day_nodes], ignore_index=True)

            # the first time period is completed by the data of the dataframe 'week_nodes'.
            month_nodes = concat([week_nodes, month_nodes], ignore_index=True)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_month = path.join(path_to_timeframe, 'month')
            if not path.exists(path_to_month):
                makedirs(path_to_month)

            # Creates the name of the file and convert the Dataframe into JSON file
            json_name = 'nodes_month_' + \
                list_dir_nodes[len_list_nodes-31] + \
                '_to_' + list_dir_nodes[-1] + '.json'
            path_to_dump = path.join(path_to_month, json_name)
            month_nodes.to_json(path_to_dump, orient='columns')

            # -------------------- Create a trimester.json --------------------
            # Creates a first time period between 92 days ago and 31 days ago
            # This first time period will be completed after
            for folder in list_dir_nodes[len_list_nodes-92:len_list_nodes-31]:
                # Create the path to the directory where the JSON files are
                # and list every JSON in the directory
                path_to_folder = path.join(path_to_sensor_nodes, folder)
                json_list = [j for j in listdir(path_to_folder)]

                # Creates a path to the raw data for the first node
                # and loads it in a dictionary
                path_to_node_1 = path.join(path_to_folder, json_list[0])
                with open(path_to_node_1, 'r') as data_node_1:
                    data_nodes_1_raw = json.load(data_node_1)
                data_node_1.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                dict_node = {'Timestamps': [], self.__nodes[0]: []}
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        dict_node['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        dict_node[self.__nodes[0]].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    dict_node['Timestamps'].append(folder)
                    dict_node[self.__nodes[0]].append(nan)
                # Convert the dictionary in pandas.Dataframe
                # for a better management of the addition of data
                day_nodes = DataFrame(dict_node)

                # Repeat the operation for the other nodes
                for node in self.__nodes[1:]:
                    path_to_node = path.join(
                        path_to_folder, json_list[self.__nodes.index(node)])

                    with open(path_to_node) as node_json:
                        data_nodes_raw = json.load(node_json)
                    node_json.close()

                    buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                    sr = Series([], name=node, dtype=float)
                    for dic in buckets:
                        sr.loc[buckets.index(dic)] = dic['data']['value']

                    # The daily data for each node are stored in pandas Series
                    # that can be added to the dataframe
                    # This operation is useful because if a node has less data due to an error,
                    # the insertion in the dataframe will fill the gaps with the value 'NaN'.
                    day_nodes.insert(loc=len(day_nodes.columns),
                                     column=sr.name, value=sr)

                # When the data for a day is retrieved,
                # it is concatenated into the Dataframe of the first time period.
                trimester_nodes = concat(
                    [trimester_nodes, day_nodes], ignore_index=True)

            # the first time period is completed by the data of the dataframe 'month_nodes'.
            trimester_nodes = concat(
                [month_nodes, trimester_nodes], ignore_index=True)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_trimester = path.join(path_to_timeframe, 'trimester')
            if not path.exists(path_to_trimester):
                makedirs(path_to_trimester)

            # Creates the name of the file and convert the Dataframe into JSON file
            json_name = 'nodes_trimester_' + \
                list_dir_nodes[len_list_nodes-92] + \
                '_to_' + list_dir_nodes[-1] + '.json'
            path_to_dump = path.join(path_to_trimester, json_name)
            trimester_nodes.to_json(path_to_dump, orient='columns')

            # -------------------- Create a semester.json --------------------
            # Creates a first time period between 183 days ago and 92 days ago
            # This first time period will be completed after
            for folder in list_dir_nodes[len_list_nodes-183:len_list_nodes-92]:
                # Create the path to the directory where the JSON files are
                # and list every JSON in the directory
                path_to_folder = path.join(path_to_sensor_nodes, folder)
                json_list = [j for j in listdir(path_to_folder)]

                # Creates a path to the raw data for the first node
                # and loads it in a dictionary
                path_to_node_1 = path.join(path_to_folder, json_list[0])
                with open(path_to_node_1, 'r') as data_node_1:
                    data_nodes_1_raw = json.load(data_node_1)
                data_node_1.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                dict_node = {'Timestamps': [], self.__nodes[0]: []}
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        dict_node['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        dict_node[self.__nodes[0]].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    dict_node['Timestamps'].append(folder)
                    dict_node[self.__nodes[0]].append(nan)
                # Convert the dictionary in pandas.Dataframe
                # for a better management of the addition of data
                day_nodes = DataFrame(dict_node)

                # Repeat the operation for the other nodes
                for node in self.__nodes[1:]:
                    path_to_node = path.join(
                        path_to_folder, json_list[self.__nodes.index(node)])

                    with open(path_to_node) as node_json:
                        data_nodes_raw = json.load(node_json)
                    node_json.close()

                    buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                    sr = Series([], name=node, dtype=float)
                    for dic in buckets:
                        sr.loc[buckets.index(dic)] = dic['data']['value']

                    # The daily data for each node are stored in pandas Series
                    # that can be added to the dataframe
                    # This operation is useful because if a node has less data due to an error,
                    # the insertion in the dataframe will fill the gaps with the value 'NaN'.
                    day_nodes.insert(loc=len(day_nodes.columns),
                                     column=sr.name, value=sr)

                # When the data for a day is retrieved,
                # it is concatenated into the Dataframe of the first time period.
                semester_nodes = concat(
                    [semester_nodes, day_nodes], ignore_index=True)

            # the first time period is completed by the data of the dataframe 'trimester_nodes'.
            semester_nodes = concat(
                [trimester_nodes, semester_nodes], ignore_index=True)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_semester = path.join(path_to_timeframe, 'semester')
            if not path.exists(path_to_semester):
                makedirs(path_to_semester)

            # Creates the name of the file and convert the Dataframe into JSON file
            json_name = 'nodes_semester_' + \
                list_dir_nodes[len_list_nodes-183] + \
                '_to_' + list_dir_nodes[-1] + '.json'
            path_to_dump = path.join(path_to_semester, json_name)
            semester_nodes.to_json(path_to_dump, orient='columns')

            # -------------------- Create a year.json --------------------
            # Creates a first time period between 365 days ago and 183 days ago
            # This first time period will be completed after
            for folder in list_dir_nodes[len_list_nodes-365:len_list_nodes-183]:
                # Create the path to the directory where the JSON files are
                # and list every JSON in the directory
                path_to_folder = path.join(path_to_sensor_nodes, folder)
                json_list = [j for j in listdir(path_to_folder)]

                # Creates a path to the raw data for the first node
                # and loads it in a dictionary
                path_to_node_1 = path.join(path_to_folder, json_list[0])
                with open(path_to_node_1, 'r') as data_node_1:
                    data_nodes_1_raw = json.load(data_node_1)
                data_node_1.close()

                # Isolate the list of dictionaries
                # where the useful data are in the raw data dictionary
                buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
                dict_node = {'Timestamps': [], self.__nodes[0]: []}
                try:
                    for dic in buckets:
                        # Retrieves the timestamp and data for each dictionary
                        dict_node['Timestamps'].append(
                            dic['timestamps'].get('value_as_string'))
                        dict_node[self.__nodes[0]].append(dic['data']['value'])
                except IndexError:  # except if the list is empty
                    dict_node['Timestamps'].append(folder)
                    dict_node[self.__nodes[0]].append(nan)
                # Convert the dictionary in pandas.Dataframe
                # for a better management of the addition of data
                day_nodes = DataFrame(dict_node)

                # Repeat the operation for the other nodes
                for node in self.__nodes[1:]:
                    path_to_node = path.join(
                        path_to_folder, json_list[self.__nodes.index(node)])

                    with open(path_to_node) as node_json:
                        data_nodes_raw = json.load(node_json)
                    node_json.close()

                    buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                    sr = Series([], name=node, dtype=float)
                    for dic in buckets:
                        sr.loc[buckets.index(dic)] = dic['data']['value']

                    # The daily data for each node are stored in pandas Series
                    # that can be added to the dataframe
                    # This operation is useful because if a node has less data due to an error,
                    # the insertion in the dataframe will fill the gaps with the value 'NaN'.
                    day_nodes.insert(loc=len(day_nodes.columns),
                                     column=sr.name, value=sr)

                # When the data for a day is retrieved,
                # it is concatenated into the Dataframe of the first time period.
                year_nodes = concat([year_nodes, day_nodes], ignore_index=True)

            # the first time period is completed by the data of the dataframe 'semester_nodes'.
            year_nodes = concat(
                [semester_nodes, year_nodes], ignore_index=True)

            # Create the path to the directory where the JSON file will be saved
            # Create the directory if needed
            path_to_year = path.join(path_to_timeframe, 'year')
            if not path.exists(path_to_year):
                makedirs(path_to_year)

            # Creates the name of the file and convert the Dataframe into JSON file
            json_name = 'nodes_year_' + \
                list_dir_nodes[len_list_nodes-365] + \
                '_to_' + list_dir_nodes[-1] + '.json'
            path_to_dump = path.join(path_to_year, json_name)
            year_nodes.to_json(path_to_dump, orient='columns')


if __name__ == '__main__':
    ha = Harvest()
    ha.fetch()
