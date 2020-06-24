# -*- coding:utf-8 -*-

import pandas as pd
import smartflow.collector as collector
import smartflow.projector as projector
#import smartflow.forest as forest


class Rules:    #Dictionnaire de chaque capteurs avec ses règles associées 
    list_of_rules = list_of_rules = {'Capteurs': ['Température','Humidité','Luminosité','Présence','Sonore'], 'Règles' : [1,2,3,4,5]}


class Solutions:    #Dictionnaires de chaques anomalies pour un capteur avec les solutions associées
    solutions_temperature = {'Anomalies': [], 'Solutions': []}
    solutions_humidite = {'Anomalies': [], 'Solutions': []}
    solutions_luminosite = {'Anomalies': [], 'Solutions': []}
    solutions_presence = {'Anomalies': [], 'Solutions': []}
    solutions_sonore = {'Anomalies': [], 'Solutions': []}


"""Nom de chaques capteurs sur Kibana
    captor = "temperature"
    captor = "humidity"
    captor = "light"
    captor = "pir"
    captor = "sound"
"""

def analyse(captor):

    #Instancie un objet de la classe Collector (sur le script collector.py)
    collect_temperature = collector.Collector(captor)   #Le capteur choisi est en argument pour définir l'objet

    #Récupère le dictionnaire contenant les données du capteur et le transforme en DataFrame pandas
    daily_data_dic = collect_temperature.get_data()
    df_T = pd.DataFrame(daily_data_dic)

    #Définitions des axes pour le script projector.py
    X = df_T.index
    Y = df_T.value   

    #Appel du script projector.py pour afficher l'évolution des données
    proj_T = projector.Projector(X, Y, captor)
    graph = proj_T._displayAnalyses()

    return graph    #retourne le graphique pour l'afficher sur le site Flask


if __name__ == "__main__":
    analyse()