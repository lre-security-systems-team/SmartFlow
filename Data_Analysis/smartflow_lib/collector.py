# -*- coding:utf-8 -*-


import json
from os import path, listdir
from re import search

from numpy import nan
from pandas import DataFrame, Series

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
        self.__data_dict = {}

    def collect_from_datalake(self, time, config_node=None):
        """
        Function to retrieve raw data saved in JSON format, 
        isolate useful data for analysis and return them into a dictionary, 
        or Dataframe if config_node == 'all'.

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

    def __get_meandata(self, time):
        """
        Method to retrieve data from one type of sensor over one day

        Parameters
        ----------
        time : 
            Defines the time period over which the data is to be retrieved
        """

        path_to_mean_sensor = path.join(
            PATH_TO_DATA_MEAN_DIRECTORY, self.__sensor)

        path_to_timeframe = path.join(
            PATH_TO_TIMEFRAME_MEAN, self.__sensor, time)

        if time == 'day':  # If the specified time period is 'day'
            # List of all the days in the Data Lake
            day_list = [f for f in listdir(path_to_mean_sensor) if not path.isfile(
                path.join(path_to_mean_sensor, f))]
            # List of all the files in the latest directory i.e. the last day
            day_json = [f for f in listdir(
                path.join(path_to_mean_sensor, day_list[-1]))]

            # Creates a path to the raw data for the day and loads it
            # in a dictionary
            path_to_json = path.join(
                path_to_mean_sensor, day_list[-1], day_json[-1])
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

        path_to_sensor_nodes = path.join(
            PATH_TO_DATA_NODES_DIRECTORY, self.__sensor)
        path_to_timeframe = path.join(
            PATH_TO_TIMEFRAME_NODES, self.__sensor, time)

        if time == 'day':  # If the specified time period is 'day'
            # List of all the days in the Data Lake
            day_list_nodes = [f for f in listdir(path_to_sensor_nodes) if not path.isfile(
                path.join(path_to_sensor_nodes, f))]

            # List of all the nodes in the latest directory i.e. the last day
            path_to_folder = path.join(
                path_to_sensor_nodes, day_list_nodes[-1])
            day_json_nodes = [f for f in listdir(path_to_folder)]

            # Creates a path to the raw data for the first node
            # and loads it in a dictionary
            path_to_node_1 = path.join(path_to_folder, day_json_nodes[0])
            with open(path_to_node_1, 'r') as data_node_1:
                data_nodes_1_raw = json.load(data_node_1)
            data_node_1.close()

            # Isolate the list of dictionaries
            # where the useful data are in the raw data dictionary
            buckets = data_nodes_1_raw['aggregations']['sensor']['buckets']
            dict_node = {'Timestamps': [], self.__nodes[0]: []}
            try:
                for dic in buckets:
                    dict_node['Timestamps'].append(
                        dic['timestamps'].get('value_as_string'))
                    dict_node[self.__nodes[0]].append(dic['data']['value'])
            except IndexError:  # except if the list is empty
                dict_node['Timestamps'].append(day_list_nodes[-1])
                dict_node[self.__nodes[0]].append(nan)
            # Convert the dictionary in pandas.Dataframe
            # for a better management of the addition of data
            self.__data_dict = DataFrame(dict_node)

            # Repeat the operation for the other nodes
            for node in self.__nodes[1:]:
                path_to_node = path.join(
                    path_to_folder, day_json_nodes[self.__nodes.index(node)])

                with open(path_to_node) as node_json:
                    data_nodes_raw = json.load(node_json)
                node_json.close()

                buckets = data_nodes_raw['aggregations']['sensor']['buckets']
                sr = Series([], name=node, dtype=float)
                for dic in buckets:
                    sr.loc[buckets.index(dic)] = dic['data']['value']

                # The data for each node are stored in pandas Series
                # that can be added to the dataframe
                # This operation is useful because if a node has less data due to an error,
                # the insertion in the dataframe will fill the gaps with the value 'NaN'.
                self.__data_dict.insert(loc=len(self.__data_dict.columns),
                                        column=sr.name, value=sr)
        else:  # If the specified time period is not 'day'
            # List of all the files in the directory for the time period
            # and select the most recent JSON file
            file_list = [f for f in listdir(path_to_timeframe)]
            last_timeframe = file_list[-1]

            # Creates the path for the JSON file and loads it in a dictionary
            path_to_json = path.join(path_to_timeframe, last_timeframe)
            with open(path_to_json, 'r') as data:
                dict_node = json.load(data)
            data.close()
            self.__data_dict = DataFrame(dict_node)
