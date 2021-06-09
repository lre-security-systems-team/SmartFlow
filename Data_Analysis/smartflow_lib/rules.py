# -*- coding:utf-8 -*-

""" Defines grammar and rules processing  """
import json
from os import path, listdir
from re import search

import sys,time
import time as ti
import pathlib
from datetime import datetime, date, timedelta
import re
import pandas as pd
from numpy import nan
import string

# Set different useful paths
CUR_PATH = path.dirname(__file__)

PATH_TO_RULES = path.join(CUR_PATH, "../rules.json")
with open(PATH_TO_RULES, 'r') as r_file:
    rules_file = json.load(r_file)
r_file.close()


COMPARISONS = [
"=",
"<",
">",
"<=",
">=",
"!="
]

LABELS = r'[a-zA-Z_][a-zA-Z_0-9]*'

NUMBERS = r'\d+(\.\d*)?'

CONNECTORS = [
"and",
"or",
"after",
"before"
]

class Rules:

    def __init__(self):
        self.rules = rules_file.get("RULES")
        self.ano = pd.DataFrame({'Timestamps': [], 'Values': []})
        self.ACTIONS = [
        ("suppress",self.suppress)
        ]
    def get_rules(self):
        """
        get_the_current set of rules
        """
        return self.rules

    def suppress(self,data,label,comp,value,conn=0,time=0):
        """
        Define the suppress action.
        data : input DataFrame
        label : Which type of sensor
        comp = condition operator
        value = value threshold to suppress
        conn = before/after to give timeframe ,else 0
        time = If conn 0 then 0 else time treshold for action
        """
        if conn == 0 :
            pass
        else:
            pass

    def anomaly(self,data,label,comp,value,conn=0,time=0):
        """
        Define the conformity check.
        data : input DataFrame
        label : Which type of sensor
        comp = condition operator
        value = value threshold
        conn = before/after to give timeframe ,else 0
        time = If conn 0 then 0 else time threshold of the rule
        """
        anomaly = data.dropna()
        if conn == 0 :
            if (comp == "="):
                anomaly['anomaly'] = anomaly['Values'].apply(
                    lambda x: -1 if (x == float(value)) else 1)
            elif (comp == "<"):
                anomaly['anomaly'] = anomaly['Values'].apply(
                    lambda x: -1 if (x < float(value)) else 1)
            elif (comp == ">"):
                anomaly['anomaly'] = anomaly['Values'].apply(
                    lambda x: -1 if (x > float(value)) else 1)
            elif (comp == "<="):
                anomaly['anomaly'] = anomaly['Values'].apply(
                    lambda x: -1 if (x <= float(value)) else 1)
            elif (comp == ">="):
                anomaly['anomaly'] = anomaly['Values'].apply(
                    lambda x: -1 if (x >= float(value)) else 1)
            elif (comp == "!="):
                anomaly['anomaly'] = anomaly['Values'].apply(
                    lambda x: -1 if (x  != float(value)) else 1)
        else:
            pass
        anomaly = anomaly.loc[anomaly['anomaly'] == -1]
        anomaly = anomaly.drop(columns='anomaly')
        self.ano = pd.concat([self.ano,anomaly])

    def process_rules(self):
        """
        Parse rules and identify them then return a list of all
        instruction to process when verifying rules
        """
        rules=[]
        lines = self.rules.split("\r\n")
        #Gestion des lignes vides
        vide = []
        for i in range (0,len(lines)):
            if (len(lines[i]) == 0):
                vide.insert(0,i)
        for elm in vide:
            lines.pop(elm)

        for rule in lines:
            action_check = 0
            print(rule)
            #tokenize
            tokens = []
            splitted = rule.split(" ")
            for word in splitted:
                tokens.append(word)
            for action in self.ACTIONS:
                if action[0] == tokens[0]:
                    action_check = 1
                    act = action[1]
            # Une action est effectué
            if action_check == 1:
                if len(tokens) == 4: # pas de contrainte de Temps
                    rules.insert(0,[act,(tokens[1],tokens[2],tokens[3],0,0)]) # On utiliser insert pour avoir les actions avant les règles de conformités
                else : # contrainte de temps
                    rules.insert(0,[act,(tokens[1],tokens[2],tokens[3],tokens[4],tokens[5])])
            # Régle de conformité
            else:
                if len(tokens) == 3: # pas de contrainte de Temps
                    rules.append([self.anomaly,(tokens[0],tokens[1],tokens[2],0,0)])
                else : # contrainte de temps
                    rules.append([self.anomaly,(tokens[0],tokens[1],tokens[2],tokens[3],tokens[4])])

        return rules
    # Verify_rules for current version of SmartFlow
    def verify_rules(self,data,sensor,rules):
        """
        Check the dataset with the differents rules
        then return the same dataset with rules_anomaly and actions performed
        depending on rules
        """
        for elm in rules:
            # Vérifier si la règle correspond a notre type de capteur
            if (elm[1][0] == sensor):
                elm[0](data,elm[1][0],elm[1][1],elm[1][2],elm[1][3],elm[1][4])
            elif (elm[1][2] == sensor):
                elm[0](data,elm[1][2],elm[1][1],elm[1][0],elm[1][3],elm[1][4])
            else:
                pass
        return self.ano
