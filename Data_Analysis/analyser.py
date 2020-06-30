# -*- coding:utf-8 -*-

import pandas as pd
import smartflow.collector as collector
import smartflow.projector as projector
#import smartflow.forest as forest


class Rules:  # Dictionary with every sensor and its associated rule(s)
    list_of_rules = {
        'Sensors': ['Temperature', 'Humidity', 'Luminosity', 'Presence', 'Sound'],
        'Rules': [1, 2, 3, 4, 5]
        }


class Solutions:  # Dictionaries of every sensor's anomalies and their associated solutions 
    solutions_temperature = {'Anomalies': [], 'Solutions': []}
    solutions_humidity = {'Anomalies': [], 'Solutions': []}
    solutions_luminosity = {'Anomalies': [], 'Solutions': []}
    solutions_presence = {'Anomalies': [], 'Solutions': []}
    solutions_sound = {'Anomalies': [], 'Solutions': []}


"""Name of each sensor in Kibana
    sensor = "temperature"
    sensor = "humidity"
    sensor = "light"
    sensor = "pir"
    sensor = "sound"
"""


def analyse(sensor):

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

    return graph  # Return the graph to display it in the Flask website 
