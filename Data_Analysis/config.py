import analyser as an
import smartflow_lib.collector as co
import smartflow_lib.forest as fo

import json
from os import path
import pandas as pd

"""Name of each sensor in Kibana
        sensor = "temperature"
        sensor = "humidity"
        sensor = "light"
        sensor = "pir"
        sensor = "sound"
"""

# Defines the path to open the file config.json
cur_path = path.dirname(__file__)
path_to_config = path.join(cur_path, "config.json")

# Load the json file into a dictionary
with open(path_to_config, 'r') as config_file:
    conf_file = json.load(config_file)
config_file.close()


class Config:
    """
    Configuration class containing the parameters necessary for the proper 
    functioning of the various algorithms of the system  

    Also used to define the data analysis workflow.

    Parameters
    ----------
    rules : Dict, pandas Series or Dataframe
        Used to define the rules for the rule checking algorithm.
    solutions : Dict, pandas Series or Dataframe
        Used to define basic solutions to display when anomalies are detected.
    sensors : List or array-like
        List every sensor type used in the system.
    nodes : List or array-like
        List every nodes used in the system.
    idServer : Dict, pandas Series or Dataframe
        Used to define the rules for the rule checking algorithm.
    workflow : List or array-like
        List of actions to be carried out for data analysis, in chronological order.
    """

    def __init__(self):
        # Dictionary of rules for each sensor
        self._rules = conf_file.get("RULES")

        # Dictionary of solutions for each anomaly
        self._solutions = conf_file.get("SOLUTIONS")

        # List of the sensors of the system
        self._sensors = conf_file.get("SENSORS")

        # List of the nodes to be imported from data server
        # ["node: \"zigduino\\-{}\"".format(i) for i in range(1, 70)]
        self._nodes = conf_file.get("NODES")

        # Dictionary with the server address, login and password
        # /!\ HARD-CODED FOR PROTOTYPING PURPOSE /!\
        self._idServer = pd.Series(
            index=['SERVER', 'LOGIN', 'PASSWORD'],
            name='ID',
            data=conf_file.get("SERVER_ID")
        )

        # List of actions to be carried out for data analysis, in chronological order
        self._workflow = []

    # ---------- Getters for Config's variables ----------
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

    # ---------- Setter for the workflow variable ----------
    def workflow_setter(self, sensor, timeframe):
        """
        Instantiates the classes necessary for data analysis 
        and list the actions to be carried out, in chronological order

        :rtype: list
        :type sensor: str
        :type timeframe: str
        """
        col = co.Collector(sensor)
        iso_fo = fo.Forest(
            n_estimators=200, max_samples='auto', contamination=0.11)
        ana = an.Analyser(sensor, timeframe, col, iso_fo)

        self._workflow = [
            ana.verify_nodes(),
            ana.verify_rules(),
            ana.isolation_forest(),
            ana.display_chart(ana.sensor)
        ]
