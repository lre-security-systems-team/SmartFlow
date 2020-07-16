import analyser as an
import smartflow_lib.collector as collector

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
        self._idServer = {
            "SERVER": 'bics-es.u-strasbg.fr',
            "LOGIN": 'bics',
            "PASSWORD": 'LQ//Gpm8KM3nQex+gj9GqvW05jKp3yJ9YwEcYUWnzc0='
        }
        # dictionary with the server adress, login and password - /!\ HARD-CODED FOR PROTOTYPING PURPOSE /!\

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


    # launching the workflow of data analysis
    def workflow(self, active_sensor=Config.sensors[0]):
        """
        sensor = active_sensor

        an = analyser.Analyser(sensor)
        an._verify_nodes()
        an._verify_rules()
        an._isolation_forest()

        co = collector.Collector(sensor)
        data = co._collect_from_datalake()
        X = data['timestamps']
        Y = data['values']

        pr = projector.Projector(X, Y, sensor)
        picture = pr._displayAnalyses
        """
        pass


if __name__ == "__main__":
    conf = Config()
