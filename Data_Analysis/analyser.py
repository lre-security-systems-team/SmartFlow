# -*- coding:utf-8 -*-

import pandas as pd
import smartflow.collector as collector
import smartflow.projector as projector
#import smartflow.forest as forest


class Rules:
    list_of_rules = list_of_rules = {'Capteurs': ['Température','Humidité','Luminosité','Présence','Sonore'], 'Règles' : [1,2,3,4,5]}


class Solutions:
    solutions_temperature = {'Anomalies': [], 'Solutions': []}
    solutions_humidite = {'Anomalies': [], 'Solutions': []}
    solutions_luminosite = {'Anomalies': [], 'Solutions': []}
    solutions_presence = {'Anomalies': [], 'Solutions': []}
    solutions_sonore = {'Anomalies': [], 'Solutions': []}


"""
    captor = "temperature"
    captor = "humidity"
    captor = "light"
    captor = "pir"
    captor = "sound"
"""

def analyse(captor):

    collect_temperature = collector.Collector(captor)
    daily_data_dic = collect_temperature.get_data()
    df_T = pd.DataFrame(daily_data_dic)

    X = df_T.index
    Y = df_T.value   

    proj_T = projector.Projector(X, Y, captor)
    transfert = proj_T._displayAnalyses()

    return transfert


if __name__ == "__main__":
    analyse()