# -*- coding:utf-8 -*-

import smartflow_lib.collector as co
import smartflow_lib.projector as pr
import smartflow_lib.forest as fo

import pandas as pd

"""Name of each sensor in Kibana
    sensor = "temperature"
    sensor = "humidity"
    sensor = "light"
    sensor = "pir"
    sensor = "sound"
"""

class Analyser:
    def __init__(self, sensor, config_nodes, workflow_collector, workflow_forest):
        self.sensor = sensor
        self.nodes = config_nodes

        self.mean_data = pd.DataFrame({'Timestamps': [], 'Sensors\' data' : []})
        self.node_data = pd.DataFrame({'Timestamps': [], self.nodes[0]: []})

        self.col = workflow_collector
        self.iso = workflow_forest

    def _start_analysis(self):
        pass

    def _display_chart(self, active_sensor):
        sensor = active_sensor
        data = pd.DataFrame(self.col._collect_from_datalake())

        X = data['Timestamps']
        Y = data['Values']

        proj = pr.Projector(X, Y, sensor)
        picture = proj._displayAnalyses()

        return picture

    def __verify_nodes(self, nodes_list):
        nodes = nodes_list

        data_dic = self.col._collect_from_datalake(nodes[0])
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