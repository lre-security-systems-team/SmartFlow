# -*- coding:utf-8 -*-

import config as cfg
import smartflow_lib.collector as co
#import smartflow_lib.forest as forest

import pandas as pd

"""Name of each sensor in Kibana
    sensor = "temperature"
    sensor = "humidity"
    sensor = "light"
    sensor = "pir"
    sensor = "sound"
"""
conf = cfg.Config()


class Analyser:
    def __init__(self, sensor=conf.sensors[0]):
        self.mean_data = pd.DataFrame()
        self.node_data = pd.DataFrame()
        
        self.sensor = sensor
        self.nodes = conf.nodes

        self.col = co.Collector(self.sensor)

    def _verify_nodes(self):
        pass

    def _verify_rules(self):
        pass

    def _isolation_forest(self):
        # call forest._iso_mean()
        # call forest._iso_node()
        pass


"""def analyse(sensor):

    # Instantiate an object of class Collector (on collector.py)
    # The chosen sensor is in argument to define the object
    collect = collector.Collector(sensor)

    # Recover the dictionary containing the sensor's data and convert it in Pandas' DataFrame
    daily_data_dic = collect.get_data()
    df_C = pd.DataFrame(daily_data_dic)

    # Definition of the axes for the script projector.py
    X = df_C.index
    Y = df_C.value

    # Call of projector.py to display the daily data evolution
    proj_C = projector.Projector(X, Y, sensor)
    graph = proj_C._displayAnalyses()

    return graph  # Return the graph to display it in the Flask website """
