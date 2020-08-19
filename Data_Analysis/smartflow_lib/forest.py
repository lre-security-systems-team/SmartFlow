# -*- coding:utf-8 -*-

import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest


class Forest:
    def __init__(self, n_estimators=200, max_samples='auto', contamination=0.11):
        self.__esti = n_estimators
        self.__max_s = max_samples
        self.__cont = contamination

    def iso_mean(self, dataframe):
        model = IsolationForest(n_estimators=self.__esti, max_samples=self.__max_s, contamination=self.__cont)
        model.fit(dataframe[['Values']])

        dataframe['score'] = model.decision_function(dataframe[['Values']])
        dataframe['anomaly'] = model.predict(dataframe[['Values']])

        anomaly = dataframe.loc[dataframe['anomaly'] == -1]
        # Getting rid of the columns 'anomaly which is no longer useful
        anomaly = anomaly.drop(columns='anomaly')

        return anomaly

    def iso_nodes(self):
        pass
