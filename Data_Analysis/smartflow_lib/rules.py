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

def suppress(data,label,comp,value,conn=0,time=0):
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

ACTIONS = [
("suppress",suppress)
]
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

    def get_rules(self):
        """
        get_the_current set of rules
        """
        return self.rules

    def process_rules(self):
        """
        Parse rules and identify them then return a list of all
        instruction to process when verifying rules
        """
        rules=[]
        lines = self.rules.split("\r\n")
        for rule in lines:
            print(rule)
            #tokenize
            tokens = []
            splitted = rule.split(" ")
            for word in splitted:
                tokens.append(word)
            for action in ACTIONS:
                action_check = 0
                if action[0] == tokens[0]:
                    action_check = 1
                    print(action[0])
            if action_check == 1:
                pass
            else:
                pass




        return rules

    def verify_rules(self,data,rules):
        """
        Check the dataset with the differents rules
        then return the same dataset with rules_anomaly and actions performed
        depending on rules
        """
