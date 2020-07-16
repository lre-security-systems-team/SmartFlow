# -*- coding:utf-8 -*-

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

class Analyser:
    def __init__(self, sensor, nodes_list):
        self.mean_data = pd.DataFrame({'Timestamps': [], 'Sensors\' data' : []})
        self.node_data = pd.DataFrame({'Timestamps': [], self.nodes[0]: []})
        
        self.sensor = sensor
        self.nodes = nodes_list

        self.col = co.Collector(self.sensor)

    def _start_analysis():
        pass

    def __verify_nodes(self):
        data_dic = self.col._collect_from_datalake(self.nodes[0])
        self.node_data['Timestamps'] = data_dic['Timestamps']
        self.node_data[self.nodes[0]] = data_dic['Values']
        
        for node in self.nodes[1:]:
            data_dic = self.col._collect_from_datalake(node)
            self.node_data[node] = data_dic['Values']
        

    def __verify_rules(self):
        data_dic = self.col._collect_from_datalake()
        self.mean_data['Timestamps'] = data_dic['Timestamps']
        self.mean_data['Sensors\' data'] = data_dic['Values']

    def __isolation_forest(self):
        # call forest._iso_mean()
        # call forest._iso_node()
        pass