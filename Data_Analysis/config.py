import analyser as an
import smartflow_lib.collector as co
import smartflow_lib.forest as fo

import pandas as pd

"""Name of each sensor in Kibana
        sensor = "temperature"
        sensor = "humidity"
        sensor = "light"
        sensor = "pir"
        sensor = "sound"
"""

class Config:
    def __init__(self):
        # dictionary of rules for each sensor (maybe make one dict per sensor?)
        self._rules = {}
        # dictionary of solutions for each anomaly (maybe make one dict per sensor?)
        self._solutions = {}
        # list of the sensors to be imported from data server
        self._sensors = [
            "temperature", 
            "humidity", 
            "light", 
            "pir", 
            "sound"
            ]
        # list of the nodes to be imported from data server
        self._nodes = [
            "node: \"zigduino\\-{}\"".format(i) for i in range(1, 70)
            ]
        # dictionary with the server adress, login and password - /!\ HARD-CODED FOR PROTOTYPING PURPOSE /!\
        self._idServer = pd.Series(
            index=['SERVER', 'LOGIN', 'PASSWORD'],
            name='ID',
            data=[
                'bics-es.u-strasbg.fr',
                'bics',
                'LQ//Gpm8KM3nQex+gj9GqvW05jKp3yJ9YwEcYUWnzc0='
                ]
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

    @workflow.setter
    def workflow(self, active_sensor):
        """
        ana._start_analysis()
            ana.__display_chart()                   needs collector.py
            ana.__verify_nodes(nodes)               needs collector.py
            ana.__verify_rules()                    needs collector.py
            ana.__isolation_forest()                needs forest.py
        """
        sensor = active_sensor

        col = co.Collector(sensor, self.idServer)
        iso_fo = fo.Forest()
        ana = an.Analyser(sensor, self.nodes, col, iso_fo)

        self._workflow = [
            ana._display_chart(ana.sensor),
            ana._start_analysis()
            ]

if __name__ == "__main__":
    conf = Config()