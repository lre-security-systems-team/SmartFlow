import analyser as an
import smartflow_lib.collector as co
import smartflow_lib.forest as fo

from os import path
import pandas as pd
import json

"""Name of each sensor in Kibana
        sensor = "temperature"
        sensor = "humidity"
        sensor = "light"
        sensor = "pir"
        sensor = "sound"
"""

cur_path = path.dirname(__file__)
path_to_config = path.join(cur_path, "config.json")

with open(path_to_config, 'r') as config_file:
    conf_file = json.load(config_file)
config_file.close()


class Config:
    def __init__(self):
        # dictionary of rules for each sensor (maybe make one dict per sensor?)
        self._rules = conf_file.get("RULES")
        # dictionary of solutions for each anomaly (maybe make one dict per sensor?)
        self._solutions = conf_file.get("SOLUTIONS")
        # list of the sensors to be imported from data server
        self._sensors = conf_file.get("SENSORS")
        # list of the nodes to be imported from data server
        # ["node: \"zigduino\\-{}\"".format(i) for i in range(1, 70)]
        self._nodes = conf_file.get("NODES")
        # dictionary with the server address, login and password - /!\ HARD-CODED FOR PROTOTYPING PURPOSE /!\
        self._idServer = pd.Series(
            index=['SERVER', 'LOGIN', 'PASSWORD'],
            name='ID',
            data=conf_file.get("SERVER_ID")
        )
        #
        self._workflow = []

    # Getters for Config's variables

    @property
    def sensors(self):
        return self._sensors

    @property
    def nodes(self):
        return self._nodes

    @property
    def rules(self):
        return self._rules

    @property
    def solutions(self):
        return self._solutions

    @property
    def idServer(self):
        return self._idServer

    @property
    def workflow(self):
        return self._workflow

    def workflow_setter(self, sensor, timeframe):
        """
        ana._start_analysis()
            ana.__display_chart()                   needs collector.py
            ana.__verify_nodes(nodes)               needs collector.py
            ana.__verify_rules()                    needs collector.py
            ana.__isolation_forest()                needs forest.py
        """

        col = co.Collector(sensor)
        iso_fo = fo.Forest(n_estimators=200, max_samples='auto', contamination=0.11)
        ana = an.Analyser(sensor, timeframe, col, iso_fo)

        self._workflow = [
            ana.display_chart(ana.sensor),
            ana.start_analysis()
        ]


if __name__ == "__main__":
    conf = Config()
